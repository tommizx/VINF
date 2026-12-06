import argparse
import json
import re
import unicodedata
from collections import Counter
from pathlib import Path


INPUT_FILE = Path("spark_output/books_search_wiki.jsonl")
OUTPUT_FILE = Path("spark_output/books_search_wiki_clean.jsonl")
REPORT_FILE = Path("spark_output/books_search_wiki_clean_report.json")

WIKI_VALUE_FIELDS = (
    "wiki_authors",
    "wiki_editor",
    "wiki_publishers",
    "wiki_series",
    "wiki_series_number",
    "wiki_genres",
    "wiki_followed_by",
    "wiki_awards",
    "wiki_adaptations",
    "wiki_publication_year_candidate",
)

WIKI_SEARCH_FIELDS = (
    "wiki_genres",
    "wiki_categories_search",
    "wiki_publishers",
    "wiki_editor",
    "wiki_series",
    "wiki_series_number",
    "wiki_followed_by",
    "wiki_awards",
    "wiki_adaptations",
)

STRONG_BOOK_CATEGORY_RE = re.compile(
    r"\b(?:books|novels?|novellas?|short story collections?|memoirs?|"
    r"biographies|autobiographies|graphic novels|comic books)\b",
    re.I,
)
NON_BOOK_CATEGORY_RE = re.compile(
    r"\b(?:films?|movies?|television|songs?|music|based on|fiction about|"
    r"fiction genres?|fictional characters?|writers?|authors?|bibliograph(?:y|ies))\b",
    re.I,
)
AUTHOR_TEMPLATE_RE = re.compile(r"\{\{\s*aka\s*\}\}", re.I)
REF_RE = re.compile(r"(?is)<ref\b[^>]*/\s*>|<ref\b[^>]*>.*?</ref\s*>")
LINK_RE = re.compile(r"\[\[([^\]|]+\|([^\]]+)|([^\]]+))\]\]")


def clean_value(value):
    if value is None:
        return ""
    value = str(value).strip()
    value = REF_RE.sub("", value)
    value = re.sub(r"(?i)<br\s*/?>", "; ", value)
    value = LINK_RE.sub(lambda match: match.group(2) or match.group(3), value)
    value = re.sub(r"<[^>]+>", " ", value)
    value = re.sub(r"'{2,}", "", value)
    value = AUTHOR_TEMPLATE_RE.sub(" ", value)
    value = re.sub(r"\s+", " ", value).strip(" ;,|")

    # The infobox regex may capture a template fragment or the next parameter
    # instead of a displayable value. Keep the author's {{aka}} marker handled
    # above, and reject other unexpanded template syntax and parameter text.
    if not value or "{{" in value or "}}" in value or "=" in value:
        return ""
    return value


def normalize(value):
    value = unicodedata.normalize("NFKD", str(value or "").casefold())
    value = "".join(char for char in value if not unicodedata.combining(char))
    return " ".join(re.findall(r"[^\W_]+", value, flags=re.UNICODE))


def author_matches(book_authors, wiki_authors):
    cleaned_wiki_authors = clean_value(wiki_authors)
    wiki_key = normalize(cleaned_wiki_authors)
    if not wiki_key:
        return False
    if isinstance(book_authors, str):
        book_authors = [book_authors]
    for author in book_authors or []:
        author_key = normalize(author)
        if author_key and f" {author_key} " in f" {wiki_key} ":
            return True
    return False


def strong_book_categories(categories):
    result = []
    for category in categories or []:
        category = str(category).strip()
        if (
            category
            and STRONG_BOOK_CATEGORY_RE.search(category)
            and not NON_BOOK_CATEGORY_RE.search(category)
        ):
            result.append(category)
    return result


def reject_reason(record, cleaned_fields, author_match):
    if "bibliograph" in str(record.get("wiki_title") or "").casefold():
        return "target_page_is_bibliography"

    wiki_author = cleaned_fields.get("wiki_authors", "")
    if wiki_author and not author_match:
        return "wiki_author_conflicts_with_goodreads"
    if not author_match:
        return "no_matching_author_confirmation"

    if int(record.get("wiki_match_candidate_count") or 0) != 1:
        return "multiple_title_candidates"

    title = normalize(record.get("title"))
    canonical_title = normalize(record.get("wiki_title"))
    matched_title = normalize(record.get("wiki_match_title"))
    if matched_title != canonical_title:
        return "redirect_or_alias_requires_manual_review"

    title_matches_canonical = bool(title and title == canonical_title)
    wiki_title_text = str(record.get("wiki_title") or "")
    wiki_title_without_book_suffix = normalize(
        re.sub(r"(?i)\s+\((?:book|novel|novella)\)\s*$", "", wiki_title_text)
    )
    title_matches_recognized_suffix = bool(
        title and title == wiki_title_without_book_suffix and canonical_title != title
    )
    if not title_matches_canonical and not title_matches_recognized_suffix:
        return "canonical_title_not_exact"

    return ""


def clear_wiki_enrichment(record):
    for field in WIKI_VALUE_FIELDS:
        record[field] = ""
    record["wiki_categories_search"] = []
    record["wiki_page_id"] = None
    record["wiki_title"] = None
    record["wiki_match_title"] = None
    record["wiki_match_method"] = None
    record["wiki_author_match"] = False
    record["wiki_year_match"] = False


def clean_corpus(input_file=INPUT_FILE, output_file=OUTPUT_FILE, report_file=REPORT_FILE):
    if not input_file.is_file():
        raise FileNotFoundError(f"Spark corpus not found: {input_file}")
    if input_file.resolve() == output_file.resolve():
        raise ValueError("Choose a separate output path so the Spark corpus stays intact.")

    output_file.parent.mkdir(parents=True, exist_ok=True)
    temporary_file = output_file.with_suffix(output_file.suffix + ".tmp")
    reasons = Counter()
    before_statuses = Counter()
    after_statuses = Counter()
    accepted_count = 0
    output_rows = 0
    cleaned_field_counts = Counter()

    with input_file.open("r", encoding="utf-8", errors="replace") as source, temporary_file.open(
        "w", encoding="utf-8", newline="\n"
    ) as output:
        for line_number, line in enumerate(source, start=1):
            if not line.strip():
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError as error:
                raise ValueError(f"Malformed JSONL at {input_file}:{line_number}: {error}")
            if not isinstance(record, dict):
                raise ValueError(f"Expected a JSON object at {input_file}:{line_number}")

            before_statuses[record.get("wiki_match_status", "missing")] += 1
            has_selected_page = bool(record.get("wiki_page_id"))
            cleaned_fields = {
                field: clean_value(record.get(field)) for field in WIKI_VALUE_FIELDS
            }
            categories = strong_book_categories(record.get("wiki_categories"))
            author_match = author_matches(record.get("authors"), cleaned_fields["wiki_authors"])

            if has_selected_page:
                reason = reject_reason(record, cleaned_fields, author_match)
                if reason:
                    record["wiki_rejected_page_id"] = record.get("wiki_page_id")
                    record["wiki_rejected_title"] = record.get("wiki_title")
                    record["wiki_match_cleanup_reason"] = reason
                    clear_wiki_enrichment(record)
                    record["wiki_match_status"] = "title_match_unverified"
                    reasons[reason] += 1
                else:
                    for field, value in cleaned_fields.items():
                        record[field] = value
                    record["wiki_categories_search"] = categories
                    record["wiki_author_match"] = author_match
                    accepted_count += 1
                    for field in WIKI_SEARCH_FIELDS:
                        if record.get(field):
                            cleaned_field_counts[field] += 1

            after_statuses[record.get("wiki_match_status", "missing")] += 1
            output.write(json.dumps(record, ensure_ascii=False) + "\n")
            output_rows += 1

    temporary_file.replace(output_file)
    report = {
        "input_corpus": str(input_file),
        "cleaned_corpus": str(output_file),
        "records_written": output_rows,
        "selected_matches_retained": accepted_count,
        "matches_demoted_to_unverified": sum(reasons.values()),
        "rejection_reasons": dict(reasons),
        "match_statuses_before": dict(before_statuses),
        "match_statuses_after": dict(after_statuses),
        "wiki_field_population_after_cleanup": dict(cleaned_field_counts),
        "policy": (
            "Retain a join only with a Goodreads/Wikipedia author match, exactly "
            "one candidate page, and an exact canonical title or an exact title "
            "with a (book), (novel), or (novella) suffix. Redirect aliases, "
            "shortened titles, and subtitle matches remain unverified. Categories "
            "and genres do not establish identity."
        ),
    }
    report_file.parent.mkdir(parents=True, exist_ok=True)
    report_file.write_text(
        json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return report


def main():
    parser = argparse.ArgumentParser(
        description="Clean an existing Spark Goodreads/Wikipedia JSONL corpus."
    )
    parser.add_argument("--input", type=Path, default=INPUT_FILE)
    parser.add_argument("--output", type=Path, default=OUTPUT_FILE)
    parser.add_argument("--report", type=Path, default=REPORT_FILE)
    args = parser.parse_args()
    clean_corpus(args.input, args.output, args.report)


if __name__ == "__main__":
    main()
