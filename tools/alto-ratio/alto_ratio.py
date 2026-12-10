#!/usr/bin/env python3
# For each document a search index query matches, the share of its pages whose current ALTO an exclusion query does
# not leave out, as 'pid,ratio' lines. Reads the search index and the alto collection of the alto plugin, for example
# over a kubectl port-forward.
"""Ratio of pages per document whose ALTO is not excluded.

Pages are counted in the search index (model:page under the document's own_pid_path, or the document itself when it
is a page). A page passes when the alto collection has its current ALTO (latest:true, not orphaned) and that ALTO
does not match --exclude. A page without an ALTO does not pass, so without --exclude the ratio is the share of the
document's pages that have an ALTO at all.

--exclude is a Solr query on the alto collection, over fields such as softwareCreator, software, softwareVersion,
softwareFull and altoVersion. They are strings, so a range compares them as text: altoVersion:[* TO 3.0} works for
the single-digit ALTO versions, but list software versions as values, because '9.0' sorts after '11.0'.

Example:
    tools/alto-ratio/alto_ratio.py 'model:monograph' \\
        --exclude 'software:"ABBYY FineReader" AND softwareVersion:("9.0" OR "10.0")'
"""

import argparse
import base64
import json
import sys
import urllib.parse
import urllib.request

PAGE_MODEL = "page"
ROWS = 1000


def main():
    args = parse_args()
    search = Solr(args.search_url, args.user)
    alto = Solr(args.alto_url, args.user)

    for doc in documents(search, args.query, args.search_key):
        pid = doc["pid"]
        pages = page_count(search, doc)
        if pages == 0:
            print(f"Skipping {pid}: no pages in the search index", file=sys.stderr)
            continue

        passing = passing_count(alto, doc, args.exclude)
        print(f"{pid},{passing / pages:.4f}", flush=True)


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("query", help="search index query selecting the documents, such as 'model:monograph'")
    parser.add_argument("--exclude", help="alto collection query for the ALTOs to leave out, none by default")
    parser.add_argument("--search-url", default="http://localhost:8983/solr/search",
                        help="search index collection URL (default: %(default)s)")
    parser.add_argument("--alto-url", default="http://localhost:8983/solr/alto",
                        help="alto collection URL (default: %(default)s)")
    parser.add_argument("--search-key", default="pid",
                        help="unique key of the search index, 'compositeId' on SolrCloud (default: %(default)s)")
    parser.add_argument("--user", help="Solr login as user:password")
    return parser.parse_args()


def documents(search, query, key):
    """
    @return every document the query matches, in pages of ROWS with a cursor
    """
    params = {"q": query, "fl": "pid,model,own_pid_path", "sort": f"{key} asc", "rows": ROWS}
    cursor = "*"
    while True:
        response = search.select({**params, "cursorMark": cursor})
        yield from response["response"]["docs"]

        next_cursor = response["nextCursorMark"]
        if next_cursor == cursor:
            return
        cursor = next_cursor


def page_count(search, doc):
    if doc.get("model") == PAGE_MODEL:
        return 1
    if "own_pid_path" not in doc:
        print(f"Skipping {doc['pid']}: no own_pid_path in the search index", file=sys.stderr)
        return 0

    # A prefix query needs no escaping of the colons and slashes in the path
    response = search.select({
        "q": "*:*",
        "fq": [f"model:{PAGE_MODEL}", "{!prefix f=own_pid_path v=$path}"],
        "path": doc["own_pid_path"] + "/",
        "rows": 0,
    })
    return response["response"]["numFound"]


def passing_count(alto, doc, exclude):
    # A term query needs no escaping of the colon in the PID
    field = "pid" if doc.get("model") == PAGE_MODEL else "ancestors"
    filters = ["latest:true", "-orphaned:true", f"{{!term f={field} v=$pid}}"]
    if exclude is not None:
        filters.append(f"*:* -({exclude})")

    response = alto.select({"q": "*:*", "fq": filters, "pid": doc["pid"], "rows": 0})
    return response["response"]["numFound"]


class Solr:

    def __init__(self, url, user):
        self.url = url.rstrip("/") + "/select"
        self.headers = {"Content-Type": "application/x-www-form-urlencoded"}
        if user is not None:
            self.headers["Authorization"] = "Basic " + base64.b64encode(user.encode()).decode()

    def select(self, params):
        """
        POST, because the filters do not always fit in a URL.
        """
        body = urllib.parse.urlencode({**params, "wt": "json"}, doseq=True).encode()
        request = urllib.request.Request(self.url, data=body, headers=self.headers)
        with urllib.request.urlopen(request) as response:
            return json.load(response)


if __name__ == "__main__":
    main()
