import argparse
import json
import re
from collections import Counter
from pathlib import Path


DEFAULT_INPUT = Path("spark_output/books_search_wiki.jsonl")
DEFAULT_OUTPUT = Path("spark_output/books_search_wiki_repaired.jsonl")

TEXT_FIELDS = (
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
    "wiki_plot",
)

REF_RE = re.compile(r"(?is)<ref\b[^>]*/\s*>|<ref\b[^>]*>.*?</ref\s*>")
LINK_RE = re.compile(r"\[\[([^\]|]+)(?:\|([^\]]+))?\]\]")
PARAMETER_RE = re.compile(r"^\s*\|\s*[A-Za-z][\w -]*\s*=")
PLAIN_LIST_RE = re.compile(
    r"(?i)\{\{\s*(?:plain\s*list|plainlist|flatlist|unbulleted list)\s*\|"
)
def clean_value(value, field):
    if not isinstance(value, str) or not value.strip():
        return value

    # These are adjacent infobox parameters accidentally captured when an
    # empty value let a regex's \s* cross a newline.
    if field != "wiki_plot" and PARAMETER_RE.match(value):
        return ""

    cleaned = REF_RE.sub(" ", value)
    cleaned = re.sub(r"(?s)<!--.*?-->", " ", cleaned)
    cleaned = re.sub(r"(?i)<br\s*/?>", "; ", cleaned)
    cleaned = LINK_RE.sub(lambda match: match.group(2) or match.group(1), cleaned)
    cleaned = PLAIN_LIST_RE.sub("", cleaned)
    cleaned = re.sub(r"(?i)\b(?:thumb|thumbnail)\|(?:upright(?:=[\d.]+)?\|)?", " ", cleaned)
    cleaned = re.sub(r"={2,6}\s*([^=]+?)\s*={2,6}", r". \1. ", cleaned)
    cleaned = re.sub(r"<[^>]+>", " ", cleaned)
    cleaned = re.sub(r"'{2,}", "", cleaned)
    cleaned = cleaned.replace("{{", " ").replace("}}", " ")
    cleaned = re.sub(r"\s+", " ", cleaned).strip(" \t\r\n;,")

    if field != "wiki_plot" and PARAMETER_RE.match(cleaned):
        return ""
    return cleaned


def repair_corpus(input_file=DEFAULT_INPUT, output_file=DEFAULT_OUTPUT):
    input_file = Path(input_file)
    output_file = Path(output_file)
    if not input_file.is_file():
        raise FileNotFoundError(f"Input corpus not found: {input_file}")
    if input_file.resolve() == output_file.resolve():
        raise ValueError("Choose a separate output file; the source corpus is preserved.")

    output_file.parent.mkdir(parents=True, exist_ok=True)
    temporary_file = output_file.with_suffix(output_file.suffix + ".tmp")
    changed = Counter()
    emptied = Counter()
    record_count = 0

    with input_file.open("r", encoding="utf-8", errors="replace") as source, temporary_file.open(
        "w", encoding="utf-8", newline="\n"
    ) as output:
        for line_number, line in enumerate(source, start=1):
            if not line.strip():
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError as error:
                raise ValueError(f"Malformed JSONL at {input_file}:{line_number}: {error}") from error
            if not isinstance(record, dict):
                raise ValueError(f"Expected a JSON object at {input_file}:{line_number}")

            for field in TEXT_FIELDS:
                original = record.get(field)
                repaired = clean_value(original, field)
                if repaired != original:
                    changed[field] += 1
                    if original and not repaired:
                        emptied[field] += 1
                    record[field] = repaired

            output.write(json.dumps(record, ensure_ascii=False) + "\n")
            record_count += 1

    temporary_file.replace(output_file)
    print(f"Repaired {record_count:,} records into {output_file}.")
    print("Changed fields:", dict(changed))
    print("Emptied obvious bad captures:", dict(emptied))
    return record_count


def main():
    parser = argparse.ArgumentParser(
        description="Clean obvious wiki markup and infobox capture artifacts in JSONL."
    )
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    args = parser.parse_args()
    repair_corpus(args.input, args.output)


if __name__ == "__main__":
    main()
