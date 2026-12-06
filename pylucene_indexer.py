import argparse
import json
import re
from pathlib import Path


BOOKS_FILE = Path("spark_output/books_search_wiki_clean.jsonl")
INDEX_DIR = Path("pylucene_index")

TEXT_FIELDS = (
    "title",
    "authors",
    "description",
    "genres",
    "series",
    "language",
    "format",
    "isbn",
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

YEAR_FILTER_RE = re.compile(
    r"\byear\s*:\s*(?:([\[{])\s*(\d{4}|\*)\s+TO\s+"
    r"(\d{4}|\*)\s*([\]}])|(\d{4}))",
    re.I,
)

_VM = None


def start_jvm():
    global _VM
    try:
        import lucene
    except ImportError as error:
        raise RuntimeError(
            "PyLucene is not installed in this Python environment. "
            "Install a PyLucene build compatible with this Python and Java, "
            "then see the setup notes in README.md."
        ) from error

    if _VM is None:
        _VM = lucene.initVM(vmargs=["-Djava.awt.headless=true"])

    from java.nio.file import Paths
    from org.apache.lucene.analysis.standard import StandardAnalyzer
    from org.apache.lucene.document import (
        Document,
        Field,
        IntPoint,
        StoredField,
        StringField,
        TextField,
    )
    from org.apache.lucene.index import DirectoryReader, IndexWriter, IndexWriterConfig
    from org.apache.lucene.queryparser.classic import MultiFieldQueryParser, QueryParser
    from org.apache.lucene.search import BooleanClause, BooleanQuery, IndexSearcher
    from org.apache.lucene.store import FSDirectory

    return {
        "Paths": Paths,
        "StandardAnalyzer": StandardAnalyzer,
        "Document": Document,
        "Field": Field,
        "IntPoint": IntPoint,
        "StoredField": StoredField,
        "StringField": StringField,
        "TextField": TextField,
        "DirectoryReader": DirectoryReader,
        "IndexWriter": IndexWriter,
        "IndexWriterConfig": IndexWriterConfig,
        "MultiFieldQueryParser": MultiFieldQueryParser,
        "QueryParser": QueryParser,
        "BooleanClause": BooleanClause,
        "BooleanQuery": BooleanQuery,
        "IndexSearcher": IndexSearcher,
        "FSDirectory": FSDirectory,
    }


def field_text(value):
    if value is None:
        return ""
    if isinstance(value, (list, tuple)):
        return " ".join(str(item) for item in value if item is not None)
    return str(value)


def read_books(path: Path):
    records = []
    with path.open("r", encoding="utf-8", errors="replace") as source:
        for line_number, line in enumerate(source, start=1):
            if not line.strip():
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError as error:
                print(f"[pylucene] skipping malformed JSONL line {line_number}: {error}")
                continue
            if isinstance(record, dict):
                records.append(record)
            else:
                print(f"[pylucene] skipping non-object JSONL line {line_number}")
    return records


def build_index(books_file: Path = BOOKS_FILE, index_dir: Path = INDEX_DIR):
    if not books_file.exists():
        raise FileNotFoundError(f"Book records not found: {books_file}")

    api = start_jvm()
    index_dir.mkdir(parents=True, exist_ok=True)
    directory = api["FSDirectory"].open(api["Paths"].get(str(index_dir.resolve())))
    analyzer = api["StandardAnalyzer"]()
    config = api["IndexWriterConfig"](analyzer)
    config.setOpenMode(api["IndexWriterConfig"].OpenMode.CREATE)

    records = read_books(books_file)
    writer = api["IndexWriter"](directory, config)
    try:
        for document_id, record in enumerate(records):
            document = api["Document"]()
            document.add(api["StringField"]("doc_id", str(document_id), api["Field"].Store.YES))
            document.add(
                api["StoredField"](
                    "record_json", json.dumps(record, ensure_ascii=False, separators=(",", ":"))
                )
            )

            for field in TEXT_FIELDS:
                value = field_text(record.get(field)).strip()
                if value:
                    document.add(api["TextField"](field, value, api["Field"].Store.NO))

            year = record.get("year")
            if isinstance(year, int) and not isinstance(year, bool):
                document.add(api["IntPoint"]("year", year))
                document.add(api["StoredField"]("year", year))
            writer.addDocument(document)
        writer.commit()
    finally:
        writer.close()
        analyzer.close()
        directory.close()

    print(f"Built PyLucene index for {len(records)} books in {index_dir}.")
    return len(records)


def extract_year_filters(query: str, api):
    year_queries = []

    def replace(match):
        if match.group(5):
            minimum = maximum = int(match.group(5))
        else:
            lower, upper = match.group(2), match.group(3)
            minimum = -2147483648 if lower == "*" else int(lower)
            maximum = 2147483647 if upper == "*" else int(upper)
            if match.group(1) == "{":
                minimum += 1
            if match.group(4) == "}":
                maximum -= 1
        if minimum > maximum:
            raise ValueError("The lower year bound must not exceed the upper bound")
        year_queries.append(api["IntPoint"].newRangeQuery("year", minimum, maximum))
        return " "

    text_query = YEAR_FILTER_RE.sub(replace, query)
    text_query = re.sub(r"^\s*(?:AND|OR)\b|\b(?:AND|OR)\s*$", " ", text_query, flags=re.I)
    return text_query.strip(), year_queries


def search(index_dir: Path, query: str, limit: int = 10):
    if limit <= 0:
        return []
    if not index_dir.exists():
        raise FileNotFoundError(f"PyLucene index not found: {index_dir}; build it first")

    api = start_jvm()
    directory = api["FSDirectory"].open(api["Paths"].get(str(index_dir.resolve())))
    reader = api["DirectoryReader"].open(directory)
    analyzer = api["StandardAnalyzer"]()
    try:
        parser = api["MultiFieldQueryParser"](TEXT_FIELDS, analyzer)
        parser.setDefaultOperator(api["QueryParser"].Operator.OR)
        text_query, year_queries = extract_year_filters(query, api)
        clauses = []
        if text_query:
            clauses.append(parser.parse(parser, text_query))
        clauses.extend(year_queries)
        if not clauses:
            raise ValueError("Enter a text query or a year filter")

        if len(clauses) == 1:
            lucene_query = clauses[0]
        else:
            builder = api["BooleanQuery"].Builder()
            for clause in clauses:
                builder.add(clause, api["BooleanClause"].Occur.MUST)
            lucene_query = builder.build()

        searcher = api["IndexSearcher"](reader)
        top_docs = searcher.search(lucene_query, limit)
        results = []
        for hit in top_docs.scoreDocs:
            stored = searcher.storedFields().document(hit.doc)
            results.append(
                {
                    "score": float(hit.score),
                    "book": json.loads(stored.get("record_json")),
                }
            )
        return results
    finally:
        analyzer.close()
        reader.close()
        directory.close()


def print_results(results, query: str):
    if not results:
        print(f'No results for "{query}".')
        return
    for position, result in enumerate(results, start=1):
        book = result["book"]
        title = field_text(book.get("title")) or "Untitled"
        authors = field_text(book.get("authors"))
        year = book.get("year")
        details = " — ".join(part for part in (authors, str(year) if year else "") if part)
        print(f"{position}. {title}  [score={result['score']:.4f}]")
        if details:
            print(f"   {details}")
        if book.get("url"):
            print(f"   {book['url']}")
        wiki_details = []
        if book.get("wiki_genres"):
            wiki_details.append(f"genres: {field_text(book['wiki_genres'])}")
        categories = book.get("wiki_categories_search") or []
        if categories:
            wiki_details.append(
                "topics: " + ", ".join(str(item) for item in categories[:3])
            )
        if book.get("wiki_publishers"):
            wiki_details.append(f"publisher: {field_text(book['wiki_publishers'])}")
        if book.get("wiki_editor"):
            wiki_details.append(f"editor: {field_text(book['wiki_editor'])}")
        if book.get("wiki_series"):
            series_text = field_text(book["wiki_series"])
            if book.get("wiki_series_number"):
                series_text += f" #{field_text(book['wiki_series_number'])}"
            wiki_details.append(f"series: {series_text}")
        if book.get("wiki_followed_by"):
            wiki_details.append(f"followed by: {field_text(book['wiki_followed_by'])}")
        if book.get("wiki_awards"):
            wiki_details.append(f"awards: {field_text(book['wiki_awards'])}")
        if book.get("wiki_adaptations"):
            wiki_details.append(f"adaptations: {field_text(book['wiki_adaptations'])}")
        if wiki_details:
            print("   Wikipedia: " + " | ".join(wiki_details))


def main():
    parser = argparse.ArgumentParser(description="Build and search a PyLucene book index.")
    commands = parser.add_subparsers(dest="command", required=True)

    build_parser = commands.add_parser("build", help="build a PyLucene index from JSONL")
    build_parser.add_argument("--input", type=Path, default=BOOKS_FILE)
    build_parser.add_argument("--index", type=Path, default=INDEX_DIR)

    search_parser = commands.add_parser("search", help="search the PyLucene index")
    search_parser.add_argument("query")
    search_parser.add_argument("--index", type=Path, default=INDEX_DIR)
    search_parser.add_argument("--top", type=int, default=10)

    args = parser.parse_args()
    if args.command == "build":
        build_index(args.input, args.index)
    else:
        results = search(args.index, args.query, args.top)
        print_results(results, args.query)


if __name__ == "__main__":
    main()
