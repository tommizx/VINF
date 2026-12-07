import argparse
import json
import shutil
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StringType, StructField, StructType


BOOKS_FILE = Path("books.jsonl")
OUTPUT_FILE = Path("spark_output/books_search_wiki.jsonl")

# These names catch common book-like categories while excluding categories that
# mention books only because they describe films, authors, adaptations, etc.
BOOK_CATEGORY_RE = (
    r"(?i)\b(?:books?|novels?|novellas?|short stor(?:y|ies)|memoirs?|"
    r"biographies|autobiographies|graphic novels?|comic books?|poetry|"
    r"plays?|essays)\b"
)
NON_BOOK_CATEGORY_RE = (
    r"(?i)\b(?:films?|movies?|television|fictional characters?|"
    r"bibliograph(?:y|ies))\b"
)

WIKI_PAGE_SCHEMA = StructType(
    [
        StructField("title", StringType(), True),
        StructField("ns", StringType(), True),
        StructField("id", StringType(), True),
        StructField(
            "revision",
            StructType(
                [
                    StructField(
                        "text",
                        StructType(
                            [
                                StructField("_VALUE", StringType(), True),
                                StructField("_bytes", StringType(), True),
                                StructField("_id", StringType(), True),
                                StructField("_sha1", StringType(), True),
                            ]
                        ),
                        True,
                    )
                ]
            ),
            True,
        ),
    ]
)

INFOBOX_PATTERNS = {
    "wiki_authors": r"(?im)^\s*\|\s*(?:authors?|written[ _]?by)\s*=\s*([^\r\n]*)",
    "wiki_editor": r"(?im)^\s*\|\s*editors?\s*=\s*([^\r\n]*)",
    "wiki_publishers": r"(?im)^\s*\|\s*publishers?\s*=\s*([^\r\n]*)",
    "wiki_series": r"(?im)^\s*\|\s*series\s*=\s*([^\r\n]*)",
    "wiki_series_number": (
        r"(?im)^\s*\|\s*(?:series[ _]?(?:no|number)|release[ _]?number|volume)"
        r"\s*=\s*([^\r\n]*)"
    ),
    "wiki_genres": r"(?im)^\s*\|\s*genres?\s*=\s*([^\r\n]*)",
    "wiki_followed_by": r"(?im)^\s*\|\s*followed[ _]?by\s*=\s*([^\r\n]*)",
    "wiki_awards": r"(?im)^\s*\|\s*awards?\s*=\s*([^\r\n]*)",
    "wiki_adaptations": r"(?im)^\s*\|\s*adaptations?\s*=\s*([^\r\n]*)",
}

PLOT_PATTERN = r"(?ims)^==\s*plot\s*==\s*(.*?)(?=^==[^=].*?==\s*$|\z)"


def normalized_title(column):
    # Normalize punctuation and case, but do not infer title variants
    title = F.regexp_replace(column, "_", " ")
    title = F.regexp_replace(title, r"[^\p{L}\p{N}]+", " ")
    return F.trim(F.regexp_replace(F.lower(title), r"\s+", " "))


def clean_wikitext(column):
    value = F.regexp_replace(column, r"(?is)<ref\b[^>]*/\s*>|<ref\b[^>]*>.*?</ref\s*>", "")
    value = F.regexp_replace(value, r"(?i)<br\s*/?>", "; ")
    value = F.regexp_replace(value, r"\[\[[^\]|]+\|([^\]]+)\]\]", "$1")
    value = F.regexp_replace(value, r"\[\[([^\]]+)\]\]", "$1")
    value = F.regexp_replace(value, r"\{\{[^{}]*\}\}", " ")
    value = F.regexp_replace(value, r"<!--.*?-->|<[^>]+>", " ")
    value = F.regexp_replace(value, r"'{2,}", "")
    return F.trim(F.regexp_replace(value, r"\s+", " "))


def read_goodreads(spark, books_file: Path):
    return spark.read.json(str(books_file)).withColumn(
        "_title_key", normalized_title(F.col("title"))
    )


def read_title_candidates(spark, wiki_dump: Path, goodreads_books):
    # Build a lazy scan that retains only pages with Goodreads titles
    goodreads_titles = goodreads_books.select("_title_key").filter(
        F.col("_title_key") != ""
    ).distinct()
    return (
        spark.read.format("xml")
        .option("rowTag", "page")
        .schema(WIKI_PAGE_SCHEMA)
        .load(str(wiki_dump))
        .filter(F.col("ns") == "0")
        .select(
            F.col("id").alias("wiki_page_id"),
            F.col("title").alias("wiki_title"),
            F.col("revision.text._VALUE").alias("wikitext"),
        )
        .withColumn("_title_key", normalized_title(F.col("wiki_title")))
        .join(F.broadcast(goodreads_titles), on="_title_key", how="inner")
    )


def filter_book_categories(title_candidates):
    #Check category text only after the title-candidate cache is materialized
    return (
        title_candidates.withColumn(
            "_all_categories",
            F.regexp_extract_all(
                F.col("wikitext"),
                F.lit(r"(?i)\[\[Category:([^\]|]+)"),
                F.lit(1),
            ),
        )
        .withColumn(
            "wiki_categories_search",
            F.filter(
                F.col("_all_categories"),
                lambda category: category.rlike(BOOK_CATEGORY_RE)
                & ~category.rlike(NON_BOOK_CATEGORY_RE),
            ),
        )
        .filter(F.size("wiki_categories_search") > 0)
        .drop("_all_categories")
    )


def extract_book_fields(book_pages):
    pages = book_pages
    for field, pattern in INFOBOX_PATTERNS.items():
        pages = pages.withColumn(
            field,
            clean_wikitext(F.regexp_extract(F.col("wikitext"), pattern, 1)),
        )

    plot = F.regexp_extract(F.col("wikitext"), PLOT_PATTERN, 1)
    return (
        pages.withColumn("wiki_plot", F.substring(clean_wikitext(plot), 1, 3000))
        .withColumn(
            "wiki_publication_year_candidate",
            F.regexp_extract(
                F.col("wikitext"),
                r"(?i)(?:first published|published|publication date)[^0-9]{0,40}((?:18|19|20)\d{2})",
                1,
            ),
        )
        .drop("wikitext")
        .dropDuplicates(["_title_key"])
    )


def join_books(books, wiki_pages):
    # Keep every Goodreads row; unmatched rows have null Wikipedia fields.
    wiki_fields = [
        "_title_key",
        "wiki_page_id",
        "wiki_title",
        "wiki_categories_search",
        *INFOBOX_PATTERNS.keys(),
        "wiki_plot",
        "wiki_publication_year_candidate",
    ]
    joined = books.join(wiki_pages.select(*wiki_fields), on="_title_key", how="left")
    return joined.withColumn(
        "wiki_match_status",
        F.when(F.col("wiki_page_id").isNotNull(), F.lit("exact_title"))
        .otherwise(F.lit("no_match")),
    ).drop("_title_key")


def write_jsonl(dataframe, output_file: Path):
    output_file.parent.mkdir(parents=True, exist_ok=True)
    temporary_dir = output_file.with_name(output_file.stem + "_spark_tmp")
    if temporary_dir.exists():
        shutil.rmtree(temporary_dir)

    dataframe.coalesce(1).write.mode("overwrite").json(str(temporary_dir))
    part_file = next(temporary_dir.glob("part-*.json"), None)
    if part_file is None:
        raise RuntimeError(f"Spark did not create a JSON part file in {temporary_dir}.")
    part_file.replace(output_file)
    shutil.rmtree(temporary_dir)


def run_preflight(spark):
    # Check the pipeline logic on a tiny local XML and JSONL sample
    sample_xml = """<?xml version="1.0" encoding="UTF-8"?>
<mediawiki>
  <page>
    <title>The Tiny Book</title><ns>0</ns><id>preflight-book</id>
    <revision><text bytes="0" sha1="">{{Infobox book
| author = [[A. Writer]]
| publisher = [[Sample Press]]
| genre = [[Fantasy]]
}}
==Plot==
A short test plot.
==Reception==
This text must not appear in the plot.
[[Category:Fantasy novels]]
</text></revision>
  </page>
  <page>
    <title>Screen Adaptation</title><ns>0</ns><id>preflight-film</id>
    <revision><text bytes="0" sha1="">[[Category:Films based on novels]]</text></revision>
  </page>
</mediawiki>
"""
    sample_books = [
        {"title": "The Tiny Book!", "authors": ["A. Writer"], "url": "matched"},
        {"title": "The Tiny Book: Extra", "authors": [], "url": "title-variant"},
        {"title": "Screen Adaptation", "authors": [], "url": "filtered-page"},
    ]

    with tempfile.TemporaryDirectory(prefix="wiki_preflight_") as temp_name:
        temp_dir = Path(temp_name)
        xml_path = temp_dir / "sample.xml"
        books_path = temp_dir / "books.jsonl"
        xml_path.write_text(sample_xml, encoding="utf-8")
        books_path.write_text(
            "".join(json.dumps(book, ensure_ascii=False) + "\n" for book in sample_books),
            encoding="utf-8",
        )

        books = read_goodreads(spark, books_path)
        title_candidates = read_title_candidates(spark, xml_path, books)
        book_pages = filter_book_categories(title_candidates)
        wiki_pages = extract_book_fields(book_pages)
        output_path = temp_dir / "joined.jsonl"
        write_jsonl(join_books(books, wiki_pages), output_path)
        results = [
            row.asDict(recursive=True)
            for row in spark.read.json(str(output_path)).collect()
        ]
        by_url = {record["url"]: record for record in results}

        matched = by_url.get("matched")
        if len(results) != len(sample_books) or matched is None:
            raise RuntimeError("Preflight failed: Goodreads rows were lost in the join.")
        if matched.get("wiki_match_status") != "exact_title":
            raise RuntimeError("Preflight failed: normalized exact title did not match.")
        if matched.get("wiki_genres") != "Fantasy":
            raise RuntimeError("Preflight failed: infobox genre was not extracted.")
        if matched.get("wiki_plot") != "A short test plot.":
            raise RuntimeError("Preflight failed: Plot section extraction was incorrect.")
        if by_url["title-variant"].get("wiki_page_id") is not None:
            raise RuntimeError("Preflight failed: a non-exact title variant matched.")
        if by_url["filtered-page"].get("wiki_page_id") is not None:
            raise RuntimeError("Preflight failed: a film category passed the book filter.")

        print(
            "Preflight passed: category filter, field extraction, exact-title join, "
            "and JSON serialization."
        )


def run(books_file: Path, wiki_dump: Path, output_file: Path):
    if not books_file.is_file():
        raise FileNotFoundError(f"Goodreads records not found: {books_file}")
    if not wiki_dump.is_file():
        raise FileNotFoundError(f"Wikipedia dump not found: {wiki_dump}")

    spark = (
        SparkSession.builder.appName("GoodreadsWikipediaJoin")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        books = read_goodreads(spark, books_file)
        title_candidates = read_title_candidates(spark, wiki_dump, books)
        book_pages = filter_book_categories(title_candidates)
        wiki_pages = extract_book_fields(book_pages)
        joined = join_books(books, wiki_pages)
        print("Scanning the dump once and writing the joined corpus...", flush=True)
        write_jsonl(joined, output_file)
        print(f"Joined corpus: {output_file}")
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(
        description="Filter Wikipedia book pages and join them to Goodreads by title."
    )
    parser.add_argument("--books", type=Path, default=BOOKS_FILE)
    parser.add_argument(
        "--wiki-dump",
        type=Path,
        help="Path to enwiki-latest-pages-articles-multistream.xml.bz2.",
    )
    parser.add_argument("--output", type=Path, default=OUTPUT_FILE)
    parser.add_argument(
        "--preflight-only",
        action="store_true",
        help="Check the pipeline with a tiny sample without reading the Wikipedia dump.",
    )
    args = parser.parse_args()

    if args.preflight_only:
        spark = (
            SparkSession.builder.appName("GoodreadsWikipediaPreflight")
            .master("local[*]")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")
        try:
            run_preflight(spark)
        finally:
            spark.stop()
        return

    if args.wiki_dump is None:
        parser.error("--wiki-dump is required unless --preflight-only is used")
    run(args.books, args.wiki_dump, args.output)


if __name__ == "__main__":
    main()
