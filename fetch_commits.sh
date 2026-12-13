#!/bin/bash
# Incrementally fetches commit data for marler8997 from GitHub, day by day.
# Each day gets its own file in data/days/YYYY-MM-DD.tsv
# Format per line: repo\tsha\tadditions\tdeletions
#
# Progress is implicit: if the file for a day exists, that day is done.
# A day file is only written once every commit for that day has been fetched;
# any API failure aborts with an error so no partial day is ever saved.
#
# Commit stats are immutable per SHA, so they're cached in data/commit_stats.tsv
# (repo\tsha\tadditions\tdeletions). Re-fetching days only costs search calls.
#
# Usage:
#   ./fetch_commits.sh              # fetch missing days
#   ./fetch_commits.sh --stats      # print summary of collected data

set -euo pipefail

DATA_DIR="$(dirname "$0")/data"
DAYS_DIR="$DATA_DIR/days"
STATS_CACHE="$DATA_DIR/commit_stats.tsv"
USER="marler8997"
START_DATE="2024-04-01"
END_DATE="2026-11-21"

# Repos that aren't code (or that I don't want counted); excluded in the search query itself so they never enter the data.
EXCLUDED_REPOS=(
    "marler8997/SnowflakeAir"
    "marler8997/family-directed-services"
    "marler8997/jak"
    "marler8997/my-contribution-stats" # almost entirely the data files in this repo
    "marler8997/outer-wilds-notes"     # game text as JSON
    "marler8997/talks"                 # slide content
    "marler8997/business-strategy"     # all markdown
    "tupleapp/call-quality"            # mostly generated SVG charts and CSV
)
QUERY_EXCLUDES=""
for r in "${EXCLUDED_REPOS[@]}"; do
    QUERY_EXCLUDES+="+-repo:${r}"
done

mkdir -p "$DAYS_DIR"

if [[ "${1:-}" == "--stats" ]]; then
    total_files=$(ls "$DAYS_DIR"/*.tsv 2>/dev/null | wc -l)
    total_commits=$(cat "$DAYS_DIR"/*.tsv 2>/dev/null | wc -l)
    total_adds=$(awk -F'\t' '{s+=$3} END {print s+0}' "$DAYS_DIR"/*.tsv 2>/dev/null)
    total_dels=$(awk -F'\t' '{s+=$4} END {print s+0}' "$DAYS_DIR"/*.tsv 2>/dev/null)
    echo "Days fetched:   $total_files"
    echo "Total commits:  $total_commits"
    echo "Total lines added:   $total_adds"
    echo "Total lines deleted: $total_dels"
    echo ""
    echo "=== Per-repo totals ==="
    cat "$DAYS_DIR"/*.tsv 2>/dev/null | awk -F'\t' '{
        commits[$1]++; adds[$1]+=$3; dels[$1]+=$4
    } END {
        for (r in commits) printf "%6d commits  +%8d  -%8d  %s\n", commits[r], adds[r], dels[r], r
    }' | sort -rn
    exit 0
fi

# Exits (resumable) if the core limit is low; sleeps if the search limit is exhausted.
check_rate_limit() {
    local limits core core_reset search search_reset now
    limits=$(gh api rate_limit --jq '"\(.resources.core.remaining) \(.resources.core.reset) \(.resources.search.remaining) \(.resources.search.reset)"' | tr -d '\r')
    read -r core core_reset search search_reset <<< "$limits"
    now=$(date +%s)
    if [[ "$core" -lt 100 ]]; then
        echo "Core rate limit low (${core} remaining). Resets in $((core_reset - now))s."
        echo "Progress saved. Run again later."
        exit 0
    fi
    if [[ "$search" -lt 1 ]]; then
        local wait=$((search_reset - now + 1))
        if [[ "$wait" -gt 0 ]]; then
            echo "  (search rate limit exhausted, sleeping ${wait}s)"
            sleep "$wait"
        fi
    fi
}

# Orgs that mirror other repos (not marked as forks by GitHub). When a SHA shows
# up in several repos, lower rank wins: original repo < fork < known mirror.
MIRROR_OWNERS=("xan-Mirrored")
repo_rank() {
    local owner="${1%%/*}" m
    for m in "${MIRROR_OWNERS[@]}"; do
        [[ "$owner" == "$m" ]] && { echo 2; return; }
    done
    [[ "$2" == "true" ]] && { echo 1; return; }
    echo 0
}

SEARCH_ERR=$(mktemp)
trap 'rm -f "$SEARCH_ERR"' EXIT

declare -A cache_repo cache_stats
if [[ -f "$STATS_CACHE" ]]; then
    while IFS=$'\t' read -r repo sha adds dels; do
        cache_repo[$sha]="$repo"
        cache_stats[$sha]="${adds}"$'\t'"${dels}"
    done < "$STATS_CACHE"
fi
echo "Commit stats cache: ${#cache_stats[@]} entries"

# Generate list of all dates in range, newest first
current="$END_DATE"
dates=()
while [[ "$current" > "$START_DATE" ]] || [[ "$current" == "$START_DATE" ]]; do
    dates+=("$current")
    current=$(date -d "$current - 1 day" +%Y-%m-%d)
done

echo "Date range: $START_DATE to $END_DATE (${#dates[@]} days)"

missing=()
for d in "${dates[@]}"; do
    if [[ ! -f "$DAYS_DIR/$d.tsv" ]]; then
        missing+=("$d")
    fi
done

echo "Already fetched: $((${#dates[@]} - ${#missing[@]})) days"
echo "Remaining: ${#missing[@]} days"
echo ""

if [[ ${#missing[@]} -eq 0 ]]; then
    echo "All days fetched!"
    exit 0
fi

for day in "${missing[@]}"; do
    echo "Fetching $day..."

    # sha -> "repo fork" for every search hit this day. The same SHA can show up
    # in multiple repos (mirrors/forks); we pick one below.
    declare -A hits=()
    order=()
    total=""
    fetched=0
    merges=0
    page=1
    while true; do
        # Retries (bounded) on rate-limit errors and on incomplete_results=true
        # (search timed out server-side). Anything else fails immediately.
        attempt=1
        while true; do
            check_rate_limit
            # The search API allows 30 req/min; pace ourselves so we don't trip it.
            sleep 2.2
            if response=$(gh api "search/commits?q=author:${USER}+committer-date:${day}${QUERY_EXCLUDES}&per_page=100&page=${page}" \
                --jq '"\(.total_count) \(.incomplete_results)", (.items[] | "\(.sha) \(.repository.full_name) \(.repository.fork) \(.parents | length)")' 2>"$SEARCH_ERR" | tr -d '\r'); then
                :
            elif grep -qi "rate limit" "$SEARCH_ERR" && [[ "$attempt" -lt 5 ]]; then
                echo "  (rate limited on attempt $attempt, retrying in 65s)"
                sleep 65
                attempt=$((attempt + 1))
                continue
            else
                cat "$SEARCH_ERR" >&2
                echo "ERROR: search API failed for $day page $page (attempt $attempt)" >&2
                exit 1
            fi
            read -r page_total incomplete <<< "$(head -n1 <<< "$response")"
            if [[ "$incomplete" == "false" ]]; then
                break
            fi
            if [[ "$attempt" -ge 5 ]]; then
                echo "ERROR: search returned incomplete_results=$incomplete for $day page $page after $attempt attempts" >&2
                exit 1
            fi
            echo "  (incomplete_results=$incomplete on attempt $attempt, retrying in 10s)"
            sleep 10
            attempt=$((attempt + 1))
        done
        if [[ -z "$total" ]]; then
            total="$page_total"
            if [[ "$total" -gt 1000 ]]; then
                echo "ERROR: $day has $total results; search API caps at 1000" >&2
                exit 1
            fi
        elif [[ "$page_total" != "$total" ]]; then
            echo "ERROR: total_count changed from $total to $page_total mid-pagination for $day" >&2
            exit 1
        fi

        page_count=0
        while read -r sha repo fork nparents; do
            [[ -z "$sha" ]] && continue
            page_count=$((page_count + 1))
            if [[ ! "$nparents" =~ ^[0-9]+$ ]]; then
                echo "ERROR: unexpected parent count '$nparents' for $sha in $repo ($day)" >&2
                exit 1
            fi
            for r in "${EXCLUDED_REPOS[@]}"; do
                if [[ "$repo" == "$r" ]]; then
                    echo "ERROR: search returned excluded repo $repo ($sha) for $day; -repo: qualifier not honored" >&2
                    exit 1
                fi
            done
            # Merge commits are skipped: their diff (against the first parent) repeats
            # the merged branch's commits, or is other people's work entirely.
            if [[ "$nparents" -ge 2 ]]; then
                merges=$((merges + 1))
                continue
            fi
            if [[ -z "${hits[$sha]:-}" ]]; then
                order+=("$sha")
                hits[$sha]="$repo $fork"
            else
                read -r cur_repo cur_fork <<< "${hits[$sha]}"
                if [[ "${cache_repo[$sha]:-}" == "$cur_repo" ]]; then
                    : # keep: cache already assigned this SHA to cur_repo
                elif [[ "${cache_repo[$sha]:-}" == "$repo" ]]; then
                    hits[$sha]="$repo $fork"
                elif [[ "$(repo_rank "$repo" "$fork")" -lt "$(repo_rank "$cur_repo" "$cur_fork")" ]]; then
                    hits[$sha]="$repo $fork"
                fi
                echo "  note: $sha in both $cur_repo and $repo, using ${hits[$sha]% *}"
            fi
        done <<< "$(tail -n +2 <<< "$response")"

        fetched=$((fetched + page_count))
        if [[ "$fetched" -ge "$total" ]]; then
            break
        fi
        if [[ "$page_count" -eq 0 ]]; then
            echo "ERROR: $day got empty page $page after $fetched of $total results" >&2
            exit 1
        fi
        page=$((page + 1))
    done

    tmpfile=$(mktemp)
    for sha in "${order[@]}"; do
        read -r repo _ <<< "${hits[$sha]}"
        if [[ -n "${cache_stats[$sha]:-}" ]]; then
            stats="${cache_stats[$sha]}"
        else
            stats=$(gh api "repos/$repo/commits/$sha" \
                --jq '"\(.stats.additions)\t\(.stats.deletions)"' | tr -d '\r') || {
                echo "ERROR: failed to get stats for $sha in $repo ($day)" >&2
                rm -f "$tmpfile"
                exit 1
            }
            if [[ ! "$stats" =~ ^[0-9]+$'\t'[0-9]+$ ]]; then
                echo "ERROR: unexpected stats '$stats' for $sha in $repo ($day)" >&2
                rm -f "$tmpfile"
                exit 1
            fi
            cache_repo[$sha]="$repo"
            cache_stats[$sha]="$stats"
            printf '%s\t%s\t%s\n' "$repo" "$sha" "$stats" >> "$STATS_CACHE"
        fi
        printf '%s\t%s\t%s\n' "$repo" "$sha" "$stats" >> "$tmpfile"
    done
    unset hits

    mv "$tmpfile" "$DAYS_DIR/$day.tsv"
    echo "  -> $day: ${#order[@]} commits ($total search hits, $merges merge commits skipped)"
done

echo ""
echo "Done. Run with --stats for summary."
