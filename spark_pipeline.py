import argparse
import json
import shutil
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark import StorageLevel
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
)


BOOKS_FILE = Path("books.jsonl")
OUTPUT_DIR = Path("spark_output")

# The dump contains one current revision per page. The body of <text> is stored
# as _VALUE because the XML element also has attributes such as bytes and sha1.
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


def normalized_title(column):
    # Build a conservative case-insensitive key for exact title matching
    without_underscores = F.regexp_replace(column, "_", " ")
    punctuation_as_spaces = F.regexp_replace(
        without_underscores, r"[^\p{L}\p{N}]+", " "
    )
    return F.trim(F.regexp_replace(F.lower(punctuation_as_spaces), r"\s+", " "))


def title_prefixes(column):
    tokens = F.split(column, " ")
    return F.when(
        F.size(tokens) >= 4,
        F.transform(
            F.sequence(F.lit(4), F.size(tokens)),
            lambda count: F.concat_ws(" ", F.slice(tokens, F.lit(1), count)),
        ),
    ).otherwise(F.array())


def read_wiki_pages(spark, wiki_dump: Path):
    pages = (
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
        .withColumn(
            "wiki_redirect_target",
            F.regexp_extract(
                F.col("wikitext"),
                r"(?is)^\s*#redirect\s*\[\[([^]|#]+)",
                1,
            ),
        )
    )
    regular_pages = pages.filter(F.col("wiki_redirect_target") == "")
    redirect_aliases = (
        pages.filter(F.col("wiki_redirect_target") != "")
        .withColumn("_alias_title", F.col("wiki_title"))
        .withColumn("_target_key", normalized_title(F.col("wiki_redirect_target")))
        .join(
            regular_pages.select(
                F.col("_title_key").alias("_target_key"),
                F.col("wiki_page_id").alias("_canonical_page_id"),
                F.col("wiki_title").alias("_canonical_title"),
                F.col("wikitext").alias("_canonical_wikitext"),
            ),
            on="_target_key",
            how="inner",
        )
        .select(
            F.col("_canonical_page_id").alias("wiki_page_id"),
            F.col("_canonical_title").alias("wiki_title"),
            F.col("_canonical_wikitext").alias("wikitext"),
            F.col("_alias_title").alias("wiki_match_title"),
            F.lit("redirect").alias("_wiki_match_kind"),
            normalized_title(F.col("_alias_title")).alias("_wiki_match_key"),
        )
    )
    direct_titles = regular_pages.select(
        "wiki_page_id",
        "wiki_title",
        "wikitext",
        F.col("wiki_title").alias("wiki_match_title"),
        F.lit("title").alias("_wiki_match_kind"),
        F.col("_title_key").alias("_wiki_match_key"),
    )
    disambiguator_titles = regular_pages.select(
        "wiki_page_id",
        "wiki_title",
        "wikitext",
        F.col("wiki_title").alias("wiki_match_title"),
        F.lit("title_without_parenthetical_suffix").alias("_wiki_match_kind"),
        normalized_title(
            F.regexp_replace(
                F.col("wiki_title"),
                r"(?i)\s+\((?:book|novel|novella|short story|poem|play)\)\s*$",
                "",
            )
        ).alias("_wiki_match_key"),
    ).filter(F.col("_wiki_match_key") != "")
    return direct_titles.unionByName(disambiguator_titles).unionByName(
        redirect_aliases
    )


def clean_wiki_value(column):
    # Remove common link, reference, and formatting markup from one value
    value = F.regexp_replace(column, r"(?is)<ref\b[^>]*/\s*>", "")
    value = F.regexp_replace(value, r"(?is)<ref\b[^>]*>.*?</ref\s*>", "")
    value = F.regexp_replace(value, r"(?i)<br\s*/?>", "; ")
    value = F.regexp_replace(value, r"\[\[[^\]|]+\|([^\]]+)\]\]", "$1")
    value = F.regexp_replace(value, r"\[\[([^\]]+)\]\]", "$1")
    value = F.regexp_replace(value, r"<[^>]+>", " ")
    value = F.regexp_replace(value, r"'{2,}", "")
    value = F.regexp_replace(value, r"\s+", " ")
    return F.trim(value)


WIKI_INFOBOX_PATTERNS = {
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


def enrich_wiki_pages(wiki_pages):
    pages = wiki_pages.withColumn(
        "wiki_categories",
        F.regexp_extract_all(
            F.col("wikitext"),
            F.lit(r"(?i)\[\[Category:([^\]|]+)"),
            F.lit(1),
        ),
    ).withColumn(
        "wiki_publication_year_candidate",
        F.regexp_extract(
            F.col("wikitext"),
            r"(?i)(?:first published|published|publication date)[^0-9]{0,40}((?:18|19|20)\d{2})",
            1,
        ),
    )
    for field, pattern in WIKI_INFOBOX_PATTERNS.items():
        pages = pages.withColumn(
            field,
            clean_wiki_value(F.regexp_extract(F.col("wikitext"), pattern, 1)),
        )
    return pages.withColumn("wiki_text_length", F.length(F.col("wikitext")))


def join_books_to_wiki(books, wiki_pages):
    books = books.withColumn("_book_title_key", normalized_title(F.col("title")))
    full_titles = books.select(
        "_book_key",
        F.col("_book_title_key").alias("_book_match_key"),
        F.lit("exact_title").alias("wiki_match_method"),
        F.lit(4).alias("_title_match_rank"),
    )
    subtitle_titles = books.select(
        "_book_key",
        normalized_title(F.regexp_extract(F.col("title"), r"^([^:]+)", 1)).alias(
            "_book_match_key"
        ),
        F.lit("title_before_colon").alias("wiki_match_method"),
        F.lit(2).alias("_title_match_rank"),
    ).filter(F.col("_book_match_key") != "")
    prefix_titles = books.select(
        "_book_key",
        F.explode(title_prefixes(F.col("_book_title_key"))).alias(
            "_book_match_key"
        ),
        F.lit("shortened_title_prefix").alias("wiki_match_method"),
        F.lit(1).alias("_title_match_rank"),
    )
    match_titles = full_titles.unionByName(subtitle_titles).unionByName(prefix_titles)

    candidates = wiki_pages.join(
        F.broadcast(match_titles),
        wiki_pages["_wiki_match_key"] == match_titles["_book_match_key"],
        how="inner",
    ).drop("_wiki_match_key", "_book_match_key").join(
        books, on="_book_key", how="inner"
    )

    # A Wikipedia page can be reached through its canonical title, a redirect,
    # or a generated title variant. Keep the strongest route for each book/page.
    route_window = Window.partitionBy("_book_key", "wiki_page_id").orderBy(
        F.col("_title_match_rank").desc(),
        F.when(F.col("_wiki_match_kind") == "title", 2)
        .when(F.col("_wiki_match_kind") == "redirect", 1)
        .otherwise(0)
        .desc(),
    )
    return (
        candidates.withColumn("_route_rank", F.row_number().over(route_window))
        .filter(F.col("_route_rank") == 1)
        .drop("_route_rank")
    )


def select_book_candidates(candidates):
    categories = F.filter(
        F.col("wiki_categories"),
        lambda category: category.rlike(
            r"(?i)\b(?:books?|novels?|novellas?|short stor(?:y|ies)|fiction|nonfiction|"
            r"non-fiction|literature|poetry|poems?|plays?|memoirs?|biographies|"
            r"autobiographies|graphic novels|comic books|essays)\b"
        ),
    )
    author_key = normalized_title(F.col("wiki_authors"))
    book_author_keys = F.transform(F.col("authors"), lambda author: normalized_title(author))
    author_match = F.exists(
        book_author_keys,
        lambda author: (author != "")
        & (
            F.instr(
                F.concat(F.lit(" "), author_key, F.lit(" ")),
                F.concat(F.lit(" "), author, F.lit(" ")),
            )
            > 0
        ),
    )
    year_match = F.col("year").isNotNull() & (
        F.col("year").cast("string") == F.col("wiki_publication_year_candidate")
    )
    strong_book_categories = F.filter(
        F.col("wiki_categories_search"),
        lambda category: category.rlike(
            r"(?i)\b(?:books?|novels?|novellas?|short stor(?:y|ies)|poetry|poems?|"
            r"plays?|memoirs?|biographies|autobiographies|graphic novels|comic books)\b"
        ),
    )
    candidates = (
        candidates.withColumn("wiki_categories_search", categories)
        .withColumn("wiki_author_match", F.coalesce(author_match, F.lit(False)))
        .withColumn("wiki_year_match", F.coalesce(year_match, F.lit(False)))
        .withColumn("_strong_book_categories", strong_book_categories)
        .withColumn(
            "_book_evidence",
            F.col("wiki_author_match")
            | (
                (F.col("_title_match_rank") >= 2)
                & (
                    F.coalesce(F.col("wiki_genres") != "", F.lit(False))
                    | (F.coalesce(F.size(F.col("wiki_categories_search")), F.lit(0)) > 0)
                )
            )
            | (
                (F.col("_title_match_rank") == 1)
                & (F.coalesce(F.size(F.col("_strong_book_categories")), F.lit(0)) > 0)
            ),
        )
        .withColumn("_useful_field_count", sum(
            F.when(F.col(field) != "", 1).otherwise(0)
            for field in (
                "wiki_genres", "wiki_publishers", "wiki_editor", "wiki_series",
                "wiki_series_number", "wiki_followed_by", "wiki_awards",
                "wiki_adaptations",
            )
        ))
    )
    rank_window = Window.partitionBy("_book_key").orderBy(
        F.col("_book_evidence").desc(),
        F.col("wiki_author_match").desc(),
        F.col("_title_match_rank").desc(),
        F.col("_wiki_match_kind").asc(),
        F.size("wiki_categories_search").desc(),
        F.col("_useful_field_count").desc(),
        F.col("wiki_year_match").desc(),
        F.col("wiki_text_length").desc(),
        F.col("wiki_page_id").asc(),
    )
    return candidates.withColumn("_candidate_rank", F.row_number().over(rank_window))


def build_joined_data(spark, books_file: Path, wiki_dump: Path):
    books = spark.read.json(str(books_file)).withColumn(
        "_book_key", F.coalesce(F.col("url"), F.col("source_file"), F.col("title"))
    )
    wiki_pages = read_wiki_pages(spark, wiki_dump)
    joined = join_books_to_wiki(books, wiki_pages)
    return books, joined


def run_preflight(spark, output_dir: Path):
    output_dir.mkdir(parents=True, exist_ok=True)
    sample_xml = """<?xml version="1.0" encoding="UTF-8"?>
<mediawiki>
<page>
    <title>A Game of Thrones</title><ns>0</ns><id>preflight-page</id>
    <revision><text bytes="0" sha1="">{{Infobox book
| editor = [[Anne Groell]]
| author = [[George R. R. Martin]]
| series = [[A Song of Ice and Fire]]
| series_no = 1
| genre = [[Historical fantasy]], ''epic fantasy''
| publisher = [[Bantam Spectra]] (US)&lt;br /&gt;[[HarperCollins Voyager]] (UK)
| followed_by = [[A Clash of Kings]]
| awards = [[Locus Award]]
}}
[[Category:1996 fantasy novels]]
</text></revision>
  </page>
  <page>
    <title>A Game of Thrones (book)</title><ns>0</ns><id>preflight-redirect</id>    
    <revision><text bytes="0" sha1="">#REDIRECT [[A Game of Thrones]]</text></revision>
  </page>
</mediawiki>
"""
    with tempfile.TemporaryDirectory(
        prefix="spark_preflight_", dir=str(output_dir)
    ) as temp_name:
        temp_dir = Path(temp_name)
        xml_path = temp_dir / "sample.xml"
        xml_path.write_text(sample_xml, encoding="utf-8")

        wiki_pages = read_wiki_pages(spark, xml_path)
        sample_books = spark.sql(
            "SELECT 'A Game of Thrones: A Song of Ice and Fire' AS title, "
            "array('George R. R. Martin') AS authors, 1996 AS year, "
            "'preflight-book' AS url"
        ).unionByName(
            spark.sql(
                "SELECT 'A Game of Thrones (book)' AS title, "
                "array('George R. R. Martin') AS authors, 1996 AS year, "
                "'preflight-redirect-book' AS url"
            )
        ).withColumn("_book_key", F.col("url"))
        sample_joined = select_book_candidates(
            enrich_wiki_pages(join_books_to_wiki(sample_books, wiki_pages))
        ).drop("wikitext")
        row = sample_joined.filter(
            F.col("_book_key") == "preflight-book"
        ).select(
            "wiki_page_id",
            "wiki_editor",
            "wiki_publishers",
            "wiki_series_number",
            "wiki_followed_by",
            "wiki_awards",
            "wiki_genres",
            "wiki_authors",
            "wiki_match_method",
            "wiki_author_match",
        ).first()
        expected = {
            "wiki_page_id": "preflight-page",
            "wiki_editor": "Anne Groell",
            "wiki_publishers": "Bantam Spectra (US); HarperCollins Voyager (UK)",
            "wiki_series_number": "1",
            "wiki_followed_by": "A Clash of Kings",
            "wiki_awards": "Locus Award",
            "wiki_genres": "Historical fantasy, epic fantasy",
            "wiki_authors": "George R. R. Martin",
            "wiki_match_method": "title_before_colon",
            "wiki_author_match": True,
        }
        if row is None or row.asDict() != expected:
            raise RuntimeError(
                "Spark preflight failed: XML join or infobox extraction did not "
                f"match the expected sample. Got {None if row is None else row.asDict()}"
            )
        redirect_row = sample_joined.filter(
            F.col("_book_key") == "preflight-redirect-book"
        ).select("wiki_page_id", "wiki_match_title", "_wiki_match_kind").first()
        expected_redirect = {
            "wiki_page_id": "preflight-page",
            "wiki_match_title": "A Game of Thrones (book)",
            "_wiki_match_kind": "redirect",
        }
        if redirect_row is None or redirect_row.asDict() != expected_redirect:
            raise RuntimeError(
                "Spark preflight failed: Wikipedia redirect matching did not "
                f"match the expected sample. Got "
                f"{None if redirect_row is None else redirect_row.asDict()}"
            )

        result_path = temp_dir / "json_write_probe"
        try:
            sample_joined.write.mode("errorifexists").json(str(result_path))
            written_rows = spark.read.json(str(result_path)).count()
        except Exception as error:
            error_text = str(error)
            if "NativeIO$Windows.access0" in error_text:
                raise RuntimeError(
                    "Spark preflight failed before the Wikipedia scan: Hadoop "
                    "could not commit the JSON probe because its Windows "
                    "NativeIO access function is unavailable. Check that "
                    "HADOOP_HOME\\bin contains a hadoop.dll compatible with "
                    "the Hadoop 3.5.0 jars, alongside winutils.exe."
                ) from None
            if "HADOOP_HOME and hadoop.home.dir are unset" in error_text:
                raise RuntimeError(
                    "Spark preflight reached the JSON write but Hadoop could "
                    "not find winutils.exe. Set HADOOP_HOME to a Hadoop 3.5.0 "
                    "installation whose bin directory contains winutils.exe "
                    "and a compatible hadoop.dll, then rerun the preflight."
                ) from None
            raise
        if written_rows != 2:
            raise RuntimeError(
                "Spark preflight failed: JSON output could not be read back "
                f"(expected 2 rows, found {written_rows})."
            )


def write_single_jsonl(dataframe, output_file: Path):
    output_file.parent.mkdir(parents=True, exist_ok=True)
    temporary_dir = output_file.with_name(output_file.stem + "_spark_tmp")
    dataframe.coalesce(1).write.mode("overwrite").json(str(temporary_dir))
    part_files = list(temporary_dir.glob("part-*.json"))
    if len(part_files) != 1:
        raise RuntimeError(
            f"Expected one Spark JSON part file in {temporary_dir}, found {len(part_files)}."
        )
    part_files[0].replace(output_file)
    shutil.rmtree(temporary_dir)


def run(books_file: Path, wiki_dump: Path, output_dir: Path):
    if not books_file.is_file():
        raise FileNotFoundError(f"Book records not found: {books_file}")
    if not wiki_dump.is_file():
        raise FileNotFoundError(f"Wikipedia dump not found: {wiki_dump}")

    print(
        "Starting Spark; next the pipeline will run a quick preflight before "
        "scanning the Wikipedia dump...",
        flush=True,
    )
    spark = (
        SparkSession.builder.appName("GoodreadsWikipediaJoin")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        print(
            "Running quick Spark preflight (XML, join, regex fields, JSON write)...",
            flush=True,
        )
        run_preflight(spark, output_dir)
        print("Preflight passed; starting the Wikipedia dump scan.", flush=True)
        books, matched = build_joined_data(spark, books_file, wiki_dump)

        # Materialize only candidate pages before regex enrichment. This keeps
        # the expensive wiki-text regexes off the millions of non-candidate pages.
        matched = matched.persist(StorageLevel.MEMORY_AND_DISK)
        print(
            "Scanning the compressed Wikipedia dump once for title candidates; "
            "this may take a while...",
            flush=True,
        )
        candidate_rows = matched.count()
        print(f"Found {candidate_rows} candidate rows.", flush=True)

        enriched = enrich_wiki_pages(matched)
        ranked = select_book_candidates(enriched).persist(StorageLevel.MEMORY_AND_DISK)
        candidate_counts = enriched.groupBy("_book_key").agg(
            F.count(F.lit(1)).alias("wiki_match_candidate_count"),
            F.sort_array(F.collect_set("wiki_title")).alias(
                "wiki_match_candidate_titles"
            ),
        )
        selected_columns = [
            "_book_key",
            "wiki_page_id",
            "wiki_title",
            "wiki_match_title",
            "wiki_match_method",
            "wiki_authors",
            "wiki_author_match",
            "wiki_year_match",
            "wiki_genres",
            "wiki_categories",
            "wiki_categories_search",
            "wiki_publishers",
            "wiki_editor",
            "wiki_series",
            "wiki_series_number",
            "wiki_followed_by",
            "wiki_awards",
            "wiki_adaptations",
            "wiki_publication_year_candidate",
        ]
        selected = (
            ranked.filter(F.col("_book_evidence") & (F.col("_candidate_rank") == 1))
            .select(*selected_columns)
        )
        joined = (
            books.join(candidate_counts, on="_book_key", how="left")
            .join(selected, on="_book_key", how="left")
            .fillna({"wiki_match_candidate_count": 0})
            .withColumn(
                "wiki_match_status",
                F.when(F.col("wiki_page_id").isNotNull(), "book_evidence")
                .when(F.col("wiki_match_candidate_count") > 0, "title_match_unverified")
                .otherwise("no_title_match"),
            )
        )

        output_dir.mkdir(parents=True, exist_ok=True)
        output_file = output_dir / "books_search_wiki.jsonl"
        print(f"Writing one-row-per-book JSONL to {output_file}...", flush=True)
        write_single_jsonl(joined, output_file)

        books_read = books.count()
        enriched_books = joined.filter(F.col("wiki_match_status") == "book_evidence").count()
        title_candidate_books = candidate_counts.count()
        unmatched_books = books_read - title_candidate_books
        field_counts = {
            field: joined.filter(F.col(field).isNotNull() & (F.col(field) != "")).count()
            for field in (
                "wiki_authors", "wiki_genres", "wiki_publishers", "wiki_editor",
                "wiki_series", "wiki_series_number", "wiki_followed_by",
                "wiki_awards", "wiki_adaptations",
            )
        }
        report = {
            "books_read": books_read,
            "candidate_rows": candidate_rows,
            "books_with_title_candidates": title_candidate_books,
            "books_enriched_with_book_evidence": enriched_books,
            "title_candidates_without_book_evidence": title_candidate_books - enriched_books,
            "books_without_title_candidates": unmatched_books,
            "unique_wikipedia_pages_selected": selected.select("wiki_page_id").distinct().count(),
            "join_method": (
                "normalized exact title, Wikipedia redirect alias, title with its "
                "parenthetical suffix removed, Goodreads title before colon, or "
                "a Goodreads title prefix of at least four words"
            ),
            "candidate_policy": (
                "Select one candidate per Goodreads book only when it has a wiki "
                "genre, a book-related category, or a matching infobox author. "
                "Prefer author agreement, stronger title route, book categories, "
                "populated infobox fields, and year agreement."
            ),
            "wikipedia_attributes": [
                "wiki_page_id",
                "wiki_title",
                "wiki_match_title",
                "wiki_match_method",
                "wiki_authors",
                "wiki_author_match",
                "wiki_year_match",
                "wiki_categories",
                "wiki_publication_year_candidate",
                *WIKI_INFOBOX_PATTERNS.keys(),
                "wiki_text_length",
            ],
            "wiki_field_population": field_counts,
            "joined_jsonl": str(output_file),
        }
        (output_dir / "report.json").write_text(
            json.dumps(report, indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )

        print(json.dumps(report, indent=2, ensure_ascii=False))
        print("\nSample matches:")
        joined.select(
            "title",
            "wiki_match_status",
            "wiki_title",
            "wiki_match_method",
            "wiki_authors",
            "wiki_author_match",
        ).show(20, truncate=80)
        print(f"\nResults saved under: {output_dir}")
    finally:
        if "matched" in locals():
            matched.unpersist()
        if "ranked" in locals():
            ranked.unpersist()
        spark.stop()


def main():
    parser = argparse.ArgumentParser(
        description="Join Goodreads book records to Wikipedia pages with Spark."
    )
    parser.add_argument(
        "--books", type=Path, default=BOOKS_FILE, help="Input Goodreads JSONL file."
    )
    parser.add_argument(
        "--wiki-dump",
        type=Path,
        help="Path to the enwiki pages-articles-multistream.xml.bz2 dump.",
    )
    parser.add_argument(
        "--output", type=Path, default=OUTPUT_DIR, help="Directory for Spark outputs."
    )
    parser.add_argument(
        "--preflight-only",
        action="store_true",
        help="Test Spark XML parsing, matching, regex extraction, and JSON output, then exit.",
    )
    args = parser.parse_args()
    if args.preflight_only:
        print("Starting Spark for preflight only...", flush=True)
        spark = (
            SparkSession.builder.appName("GoodreadsWikipediaPreflight")
            .master("local[*]")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")
        try:
            run_preflight(spark, args.output)
            print("Preflight passed. No Wikipedia dump scan was started.", flush=True)
        finally:
            spark.stop()
        return
    if args.wiki_dump is None:
        parser.error("--wiki-dump is required unless --preflight-only is used")
    run(args.books, args.wiki_dump, args.output)


if __name__ == "__main__":
    main()
