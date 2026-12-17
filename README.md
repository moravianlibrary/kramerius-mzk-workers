# Kramerius MZK workers

Worker images for MZK Kramerius deployments: the upstream `curator-worker` image plus the process plugins from `plugins/`.

Plugins compile against the libraries inside the base image, so only Docker is needed and the versions always match the worker.

## Build and push

```
make test
make build
make push IMAGE=<registry>/<group>/kramerius-mzk-worker
```

Log in to the registry first with `docker login`. Use `BASE_IMAGE=...` to build on another upstream version and `TAG=...` to override the image tag.

By default the image gets every plugin under `plugins/`. To build and ship only some of them, list their directory names in `PLUGINS`, and give such an image its own name so it cannot be mistaken for the full one:

```
make build PLUGINS=ndk-import IMAGE=kramerius-mzk-worker-ndk
make push PLUGINS=alto,external-refs,object-scan,taas-ocr,ndk-import IMAGE=<registry>/<group>/kramerius-mzk-worker
```

Only the listed plugins are compiled and tested, plus the shared code in `libs/`, which every build tests. An unknown name fails the build and lists the available plugins.

## Base image updates

The `base-image` workflow checks Docker Hub daily for a newer `ceskaexpedice/curator-worker` release. It builds and tests the plugins against it, then opens a PR bumping `BASE_IMAGE` when they pass, or an issue with the build log when they don't. Unit tests do not cover runtime behaviour, so read the Kramerius diff linked in the PR before merging. The workflow never pushes an image: publish with `make push` after merging.

It needs *Settings → Actions → General → Allow GitHub Actions to create and approve pull requests*. PRs it opens do not trigger the `check` workflow (GitHub does not chain workflows on the built-in token); the bump run has already tested them.

## Plugins

### external-refs

Harvests the latest `contentLocation` of externally managed datastreams from the object store into Solr.

#### Setup

Worker `configuration.properties`:

```properties
externalRefs.solrHost=http://<solr>:8983/solr/external-refs
objectStore.path=/data/akubra/objectStore
```

The worker needs the object store mounted. The collection is created from the configset in `solr/external-refs`, which must match the schema in the deployments repository.

Users without `a_process_edit` can only start the process if `plugins/external-refs/lp.xml` is mounted as `~/.kramerius4/lp.xml` on the Kramerius API pods.

#### Running

Start it with `POST /search/api/admin/v7.0/processes`:

```json
{"defid": "external-refs", "params": {"threads": "6"}}
```

All parameters are optional, and with none of them the run reads what changed since the last successful run. The first run has nothing to compare with, so it reads everything.

| Parameter | Default | Meaning |
|---|---|---|
| `threads` | CPU count minus 2, at least 1 | Number of FOXML reader threads, as a string |
| `walkThreads` | `1` | Number of threads walking the top-level directories of the store in parallel, as a string. When the readers fall behind, the walkers read too, so a `full` run can read with up to `threads` + `walkThreads` threads |
| `ignoreDs` | `POLICY` | Comma-separated datastream IDs to skip |
| `full` | `false` | Ignore the last successful run and read everything. Cannot be combined with `since` |
| `paths` | whole store | Comma-separated path prefixes relative to the store root, see [Splitting a run](#splitting-a-run) |
| `since` | last successful run | Read files modified since this ISO-8601 instant, such as `2026-11-05T08:00:00Z`, minus an hour for clock differences. Cannot be combined with `full` |

A run fails straight away if `since` is invalid, or if a prefix in `paths` matches nothing in the store.

The last successful run is stored in the `__harvest_state__` document, so exclude it from queries with `-id:__harvest_state__`.

Corrupted FOXML files are logged as warnings and skipped, and are read again once the file changes. The run still completes and the process ends as `WARNING`, with the count in the process log. Storage read errors fail the run, and the next run repeats the same scan.

Solr timeouts, connection errors and 5xx responses are retried for about 30 minutes, and the scan slows down while it waits. If Solr stays away, or rejects a request with a 4xx, the run fails and the next run repeats the same scan.

#### Splitting a run

Reading the whole store takes one process a long time, and it has to start over if it fails. To split it, start several processes with different `paths`, so each one reads its own part.

A prefix is matched as text against the path relative to the store root. With the Akubra pattern `##/##/##`, directories are two hexadecimal characters:

| Prefix | Selects |
|---|---|
| `0` | `00` to `0f` |
| `0a` | `0a` |
| `0a/1` | `0a/10` to `0a/1f` |
| `00,01,02` | `00`, `01` and `02` |

A worker runs one process at a time and takes the next one from the queue when it is free. So you can start more parts than you have workers, and the parts spread out by themselves. If a part fails, only that part needs to run again.

A run with `paths` does not save the last successful run and does not flag orphaned refs, because it does not know about the rest of the store. Finish with one whole store run, or the next normal run reads everything again:

1. Set `replicas` of the worker group to the number of workers. Pods on one node share an NFS client, so spread them over nodes if the store is on NFS. Solr takes the combined load of all workers.
2. Write down the current time in UTC, then start the parts. This example queues 16 parts:

   ```bash
   date -u +%FT%TZ
   for part in 0 1 2 3 4 5 6 7 8 9 a b c d e f; do
     curl -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
       "$KRAMERIUS/search/api/admin/v7.0/processes" \
       -d '{"defid": "external-refs", "params": {"paths": "'"$part"'", "threads": "6"}}'
   done
   ```

3. Wait until all parts end as `FINISHED` or `WARNING`, and start any `FAILED` part again with the same `paths`.
4. Start one run without `paths`, with `since` set to the time from step 2. It reads what changed during the scan and saves the last successful run:

   ```json
   {"defid": "external-refs", "params": {"since": "2026-11-05T08:00:00Z"}}
   ```

After that, normal runs without parameters read only what changed.

#### Periodic refresh

The plugin has no schedule of its own. To keep the collection current, start a run without parameters periodically. This Kubernetes CronJob is an example to adapt, it has not been run as written:

```yaml
apiVersion: batch/v1
kind: CronJob
metadata:
  name: external-refs-refresh
spec:
  schedule: "0 1 * * *"
  concurrencyPolicy: Forbid
  jobTemplate:
    spec:
      backoffLimit: 0
      template:
        spec:
          restartPolicy: Never
          containers:
            - name: refresh
              image: <image with bash, curl and jq>
              envFrom:
                # KRAMERIUS, KEYCLOAK, CLIENT_ID, CLIENT_SECRET
                - secretRef:
                    name: external-refs-refresh
              command:
                - bash
                - -c
                - |
                  set -euo pipefail
                  token=$(curl -sf "$KEYCLOAK/realms/kramerius/protocol/openid-connect/token" \
                    -d grant_type=client_credentials -d "client_id=$CLIENT_ID" -d "client_secret=$CLIENT_SECRET" \
                    | jq -r .access_token)
                  api="$KRAMERIUS/search/api/admin/v7.0/processes"

                  for state in PLANNED RUNNING; do
                    active=$(curl -sf -H "Authorization: Bearer $token" "$api/batches?state=$state&limit=100" \
                      | jq '[.batches[].processes[] | select(.defid == "external-refs")] | length')
                    if [ "$active" -gt 0 ]; then
                      echo "A harvest is already $state, skipping"
                      exit 0
                    fi
                  done

                  curl -sf -H "Authorization: Bearer $token" -H "Content-Type: application/json" "$api" \
                    -d '{"defid": "external-refs", "params": {"threads": "6"}}'
```

- **Start after the first full build:** until a whole store run has saved the last successful run, a run without parameters reads everything.
- **Overlapping runs:** `concurrencyPolicy` only covers the job that submits the process, not the process itself, so the script asks the API whether a harvest is active.
- **Frequency:** every run walks the whole store to compare modification times, even when little changed. Check how long a run takes before choosing a schedule. On NFS the walk mostly waits for file attributes: on the MZK store, one walker read about 1,100 files/s and eight about 9,800 files/s, so with `walkThreads` at 8, walking about 78 million objects takes about 2.2 hours.
- **Failures:** a failed run does not save the last successful run, so the next run picks up its changes.
- **Removed refs:** these runs do not flag anything, so refs of deleted objects and removed datastreams stay as they are. To flag them, schedule an occasional `full` run without `paths`, which reads the whole store on one worker.

#### Results

As a side effect, a run finds corrupted FOXML files. A file counts as corrupted if it cannot be parsed as XML, or if an external datastream in it has no `ID`. Each one is logged with its PID, path and error, and the count is in the `Harvest finished` line:

```
WARNING: Skipping corrupted object uuid:... (/data/akubra/objectStore/...): org.xml.sax.SAXParseException...
```

To list them, search the process logs for `Skipping corrupted object`. To check every file, read the whole store with a first or `full` run, or with split runs covering all of it, because incremental runs read only changed files. A run does not check whether the content of a valid FOXML file is correct.

After a successful scan of the whole store (the first run, or `full`), refs the scan did not see get `orphaned=true`, except refs of corrupted objects and ignored datastreams, which it did not check. A ref that comes back resets to `false`. Incremental runs do not flag anything, because they do not read unchanged files. Split runs and `since` runs do not flag anything either, so run `full` without `paths` to flag refs in an existing collection.

### alto

Harvests where every version of each object's `ALTO` datastream is stored, and the ALTO version and processing software from its header, into Solr. One document per version, with `id` `<pid>!<storage>!<version>`, such as `uuid:...!akubra!ALTO.1`. `pid` and `version` (the datastream version ID) are separate fields, and the version the FOXML lists last, which Kramerius serves, has `latest=true`. Filter on `latest:true` to get one ALTO per object, and facet on `pid` with `facet.mincount=2` to find objects with several versions.

The storage is part of the id because one version can be a `file:` reference while a blob of the same version is left in the datastream store. For Akubra the version in the id is the one in the blob id (`uuid:...+ALTO+ALTO.0`), so it matches the blob's file name. `referenced=true` marks versions listed in the FOXML. A FOXML with more than one `ALTO` datastream counts as corrupted.

The FOXML is the only place that says where an ALTO is, so the run walks the object store and reads the content from where the FOXML points. The datastream store is not walked: the path of a managed datastream is computed from its `INTERNAL_ID` the same way Akubra computes it.

| `storage` | ALTO version | `path` |
|---|---|---|
| `akubra` | managed, `contentLocation TYPE="INTERNAL_ID"` | Relative to the datastream store, such as `3f/a2/1c/info%3Afedora%2Fuuid%3A...%2FALTO%2FALTO.0` |
| `file` | `contentLocation` with a `file:` reference, managed or external | The reference as written, such as `file:/data/ndk/alto_0001.xml` |
| `inline` | `xmlContent` or `binaryContent` in the FOXML | none |
| `url` | `contentLocation` with any other URL | The URL. Not downloaded, `status` is `unchecked` |

Only the header is parsed: reading stops at the end of `Description`, so the text of the page is never read. `softwareCreator`, `software` and `softwareVersion` hold those parts of every `processingSoftware` there (`OCRProcessing` in ALTO v2 and v3, `Processing` in v4), and `softwareFull` holds each one as a single value, such as `ABBYY ABBYY FineReader Server 14.0`. Use `softwareFull` to tell which version goes with which name when an ALTO lists several. `altoVersion` is the `SCHEMAVERSION` of the root, or else the version from the namespace.

The page's own parents come from the Kramerius search index, because a page's FOXML does not name its parents. For each batch of 500 documents the run asks the search index once for `own_pid_path` and `own_model_path` of their PIDs, with a POST `{!terms f=pid}` query, and indexes:

| Field | Value |
|---|---|
| `rootPid` | The first PID of `own_pid_path` |
| `ancestors` | `own_pid_path` without the page itself, from the root down: every own parent, no collections (`pid_paths` is not used) |
| `ownModelPath` | `own_model_path`, such as `periodical/periodicalvolume/periodicalitem/page` |

An object missing from the search index, such as a deleted one or one not indexed yet, gets none of them. The fields are as fresh as the ALTO's document: moving an issue to another volume changes only the parents' FOXML, so incremental runs do not update its pages, while a `full` run does.

`status` is `ok`, `missing` (the file does not exist), `invalid` (not well-formed or not ALTO, with the reason in `error`) or `unchecked`. Missing and invalid ALTOs are logged as warnings and end the process as `WARNING`, like corrupted FOXML. Other errors reading the datastream store or a referenced file fail the run.

#### Setup

Worker `configuration.properties`:

```properties
alto.solrHost=http://<solr>:8983/solr/alto
# The Kramerius search index, already set on a worker; solrSearchLogin and solrSearchPassword when it needs them
solrSearchHost=http://<solr>:8983/solr/search
objectStore.path=/data/akubra/objectStore
datastreamStore.path=/data/akubra/datastreamStore
datastreamStore.pattern=##/##/##
```

`datastreamStore.pattern` must be the pattern Akubra writes with. The worker needs both stores mounted, and every directory that `file:` references point into, or those ALTOs end up `missing`. `legacyfs` is not supported. The collection is created from the configset in `solr/alto`.

Users without `a_process_edit` can only start the process if `plugins/alto/lp.xml` is mounted as `~/.kramerius4/lp.xml` on the Kramerius API pods. One `lp.xml` can list several processes.

#### Running

```json
{"defid": "alto", "params": {"threads": "6", "skipOlderThan": "2026-11-01T00:00:00Z"}}
```

`threads`, `walkThreads`, `full`, `paths` and `since` work as in [external-refs](#external-refs), including [splitting a run](#splitting-a-run), [periodic refresh](#periodic-refresh) with `"defid": "alto"`, and the `__harvest_state__` document.

| Parameter | Default | Meaning |
|---|---|---|
| `skipOlderThan` | none | ISO-8601 instant. ALTO files modified before it are not read again, see below |
| `scan` | `objects` | `objects` walks the object store; `datastreams` walks the datastream store for blobs no FOXML lists, see [Unreferenced blobs](#unreferenced-blobs) |

`since` and the last successful run select which FOXML files are read. `skipOlderThan` works one level down: the FOXML is still read, so the run still sees an ALTO that moved to another storage, but an `akubra` or `file` ALTO modified before `skipOlderThan` is not opened. Its document gets the current `pid`, `version`, `latest`, `storage`, `path` and `fileModified` with an atomic update, and keeps `status`, `software` and the rest from the run that read it. Use it for a `full` run after an earlier run has read the files, setting it to that run's start time. A file that no earlier run read, but is older than `skipOlderThan`, ends up with a document that has no `status`, so find those with `-status:*`. Inline ALTOs are always read.

An incremental run does not notice a `file:` ALTO that changed while its FOXML stayed the same. A `full` run, without `skipOlderThan` or with a later one, does.

#### Orphans

After a successful scan of the whole object store (the first run, or `full`), documents with `referenced=true` that the scan did not write get `orphaned=true`: the object is gone, or no longer lists that version. ALTOs that `skipOlderThan` skipped are written too, so they are not flagged. Documents of corrupted objects are not flagged. A document that comes back resets to `false`.

#### Unreferenced blobs

The datastream store can hold ALTO blobs that no FOXML lists, such as purged versions or the content of deleted objects. A run with `"scan": "datastreams"` walks the datastream store and indexes them with `referenced=false` and `latest=false`:

```json
{"defid": "alto", "params": {"scan": "datastreams", "threads": "6"}}
```

It walks the store with one thread, so `walkThreads` is rejected. Only blobs named `info:fedora/<pid>/ALTO/<version>` are considered. Whether a FOXML lists a blob comes from this collection, not from the FOXML: for every 500 blobs the run asks Solr for their documents, and leaves alone a blob whose document has `referenced=true` and is not orphaned, because a scan of the object store has read it. Every other blob is read and indexed as unreferenced. Its id is the same `<pid>!akubra!<version>` a FOXML reference to it would get, so a later object scan that finds it listed turns it back into `referenced=true`.

So run it after a full object scan: that scan flags versions the FOXML no longer lists as orphaned, and this one then indexes their blobs as unreferenced. Find them with `referenced:false -orphaned:true`.

- It reads the whole store every time, because a blob becomes unreferenced when its FOXML changes, not the blob itself. `full` and `since` are rejected.
- `paths` splits it as for the object store, with prefixes relative to the datastream store. Only a run without `paths` flags documents of unreferenced blobs that are gone as `orphaned=true`.
- `skipOlderThan` does not read again an unreferenced blob that is already indexed and was modified before it. A blob without a document is always read.
- It does not save `__harvest_state__`, which belongs to the object scan.
- Invalid ALTOs end the process as `WARNING`, as in the object scan.

#### Combining with the search index

`tools/alto-ratio/alto_ratio.py` (Python, no dependencies) gives, for each document a search index query matches, the share of its pages whose current ALTO an exclusion query on this collection does not leave out. With old ALTOs excluded, a low ratio marks a document with mostly old or missing OCR, a candidate for [taas-ocr](#taas-ocr):

```bash
tools/alto-ratio/alto_ratio.py 'model:monograph' --exclude 'altoVersion:[* TO 3.0}' > ratios.csv
```

Without `--exclude`, the ratio is the share of the document's pages that have an ALTO at all, which shows how complete its OCR is:

```bash
tools/alto-ratio/alto_ratio.py 'model:monograph' > coverage.csv
```

It prints `pid,ratio` lines and reads both indexes over HTTP, by default at `localhost:8983` as with a `kubectl port-forward`. See `--help` for the options.

### object-scan

Runs [external-refs](#external-refs) and the object scan of [alto](#alto) over one walk of the object store, so each FOXML is read and parsed once instead of twice. Use it instead of starting both.

Each harvest writes to its own collection and keeps its own `__harvest_state__`, exactly as when it runs alone, so you can switch between `object-scan` and the separate processes at any time.

#### Setup

The worker needs the setup of both: `externalRefs.solrHost`, `alto.solrHost`, both Akubra stores and `solrSearchHost`. Only Akubra storage is supported. For `lp.xml`, use `plugins/object-scan/lp.xml`.

#### Running

```json
{"defid": "object-scan", "params": {"threads": "6"}}
```

| Parameter | Applies to | Meaning |
|---|---|---|
| `threads`, `walkThreads`, `full`, `paths`, `since` | both | As in [external-refs](#external-refs), including [splitting a run](#splitting-a-run) and [periodic refresh](#periodic-refresh) with `"defid": "object-scan"` |
| `ignoreDs` | external-refs | As in external-refs |
| `skipOlderThan` | alto | As in alto |

Without `since` or `full`, the walk starts from the earlier of the two last successful runs, and each harvest gets only the objects modified since its own. So the first `object-scan` after only external-refs has run reads the whole store for alto, but external-refs still indexes only what changed.

If one harvest fails, for example because its Solr is down, the other one still sends its documents and records its run, and the process ends as `FAILED`. If the walk itself stops early or cannot read an object, neither records its run. An object deleted while the scan runs is not a read failure: it is logged and skipped. Problems either harvest reports end the process as `WARNING`.

The [datastream store scan](#unreferenced-blobs) stays an `alto` run with `"scan": "datastreams"`.

### taas-ocr

OCRs pages with [taas](https://github.com/moravianlibrary/tuzka-as-a-service) and replaces their `ALTO` and `TEXT_OCR`, then reindexes them.

#### Setup

Worker `configuration.properties`:

```properties
taas.url=https://<taas host>
taas.apiKey=<taas user API key>
# optional: fail the waiting pages when no result arrives for this long
taas.resultTimeoutMinutes=30
# optional: ;-separated regex=>replacement rules for image URLs, the first matching one applies
taas.imageUrlRewrite=https?://imageserver\.mzk\.cz/=>http://imageserver-proxy.k7-imageserver.svc.cluster.local:80/
```

`taas.imageUrlRewrite` sends the image downloads to the image server proxy inside the cluster instead of the public host. The is-host-rewrite-agent does the same inside Kramerius, but it does not apply here: process JVMs do not get the worker's `CATALINA_OPTS`, and the process downloads images itself.

The process also uses `solrSearchHost` (with `solrSearchLogin` and `solrSearchPassword` if needed, and `solrSearch.useCompositeId=true` when the search index is on SolrCloud, as for Kramerius itself) and the Akubra repository with its Hazelcast lock, as configured on every worker. The worker must reach taas and the image server that `IMG_FULL` points to. For `lp.xml`, use `plugins/taas-ocr/lp.xml`.

The taas client is vendored in `libs/taas-client`, see its `VENDORED.md`.

#### Running

```json
{"defid": "taas-ocr", "params": {"pids": "uuid:...;uuid:...", "domain": "kramarky"}}
```

| Parameter | Default | Meaning |
|---|---|---|
| `pids` | required | PIDs separated by `;`, `,` or white space. A page is OCRed itself; any other object stands for every page in its tree of own children (`own_pid_path` in the search index) |
| `domain` | required | taas domain. It must give both `alto` and `txt` for the API key, which the run checks before the first page |
| `options` | none | Engine options as a JSON object, such as `{"alto_profile": "basic"}`. taas validates them against the domain's schema |
| `inFlight` | `32` | How many pages may be submitted and not yet written at a time |
| `reindex` | `true` | `false` leaves the search index alone |

#### How a run works

1. The PIDs are expanded to pages from the search index. A PID that is not there, or has no pages under it, is reported and skipped.
2. Each page's `IMG_FULL` is downloaded (or read, if it is managed or a `file:` reference) and submitted to taas labelled with its PID. JPEG, PNG and TIFF are accepted; anything else fails that page.
3. Results come over the taas WebSocket. Each one replaces the page's `ALTO` (`application/xml`) and `TEXT_OCR` (`text/plain`) with one managed version, through the Kramerius Akubra repository and its lock, the same way the `updateManaged` admin endpoint and AltoEditor do. Earlier versions, whether managed, inline or `file:` references, are removed from the FOXML.
4. Every 500 written pages, and once more at the end, the run schedules one `new_indexer_index_object` subprocess of type `OBJECT` for all of them. It also does this when the run fails, so every written page gets reindexed.

The processing index holds relations, not ALTO or text, so it does not need a rebuild. The [alto](#alto) index picks the new ALTOs up with its next incremental run, because their FOXML changed.

A page that fails (no image, an OCR error, a failed write, or no result within `taas.resultTimeoutMinutes`) does not stop the run. The process then ends as `WARNING` and logs a `Failed pages:` line with their PIDs separated by `;`, ready for the `pids` of another run. It ends as `FAILED` only if no page could be written.

### ndk-import

Imports a batch of FOXML like the stock `import` process, but first moves the `ALTO` and `TEXT_OCR` content that the FOXML only references as files into the FOXML itself. Akubra then stores that content in its datastream store at ingest, so no imported object keeps a `file:` reference into the import directory, and the batch can be deleted as soon as the process finishes.

NDK batches reference these streams as managed datastreams with a `file:` location:

```xml
<datastream ID="ALTO" CONTROL_GROUP="M" STATE="A" VERSIONABLE="false">
  <datastreamVersion ID="ALTO.0" CREATED="..." MIMETYPE="text/plain">
    <contentLocation TYPE="URL" REF="file:/kramerius_ndk/import/<batch>/alto_<batch>_0001.xml.alto"/>
  </datastreamVersion>
</datastream>
```

The stock import stores such a datastream as a reference, so the object breaks once the batch is removed.

#### Setup

Worker `configuration.properties`:

```properties
# relative inputDataDir with pathRoot=ndk resolves under this directory
ndk.import.root=/data/import/ndk
# rewritten copies go to <workDir>/<process uuid>/; must not be inside ndk.import.root
ndk.import.workDir=/data/import/ndk-work
```

The worker needs the import volumes mounted read-write, including `workDir`. Users without `a_process_edit` can only start the process if `plugins/ndk-import/lp.xml` is mounted as `~/.kramerius4/lp.xml` on the Kramerius API pods. The process needs `a_import`.

#### Configuration

| Key | Default | Meaning |
|---|---|---|
| `ndk.import.root` | required | Base directory for relative paths with `pathRoot=ndk` |
| `ndk.import.workDir` | required | Where rewritten copies are written, one directory per process |
| `ndk.import.pathMap` | none | `;`-separated `from=>to` prefixes applied to absolute paths and to file references, for batches that name an older mount point, such as `/kramerius_ndk/import/=>/data/import/ndk/` |
| `ndk.import.internalize` | `ALTO,TEXT_OCR` | Datastream IDs whose file references are moved into the FOXML |
| `ndk.import.keepWorkDirOnFailure` | `true` | Keep the rewritten copy when the import or the verification fails |
| `ndk.import.lockStaleHours` | `24` | Age after which another run may take over a batch lock |
| `import.directory` | stock | Base for relative paths without `pathRoot` |

Every path, after `pathMap`, must lie under `ndk.import.root` or `import.directory`, including file references and through symlinks.

#### Parameters

Start it with `POST /search/api/admin/v7.0/processes`:

```json
{"defid": "ndk_import", "params": {"inputDataDir": "<batch uuid>", "startIndexer": "true", "pathRoot": "ndk"}}
```

| Parameter | Default | Meaning |
|---|---|---|
| `inputDataDir` | required | Batch directory, relative or absolute |
| `startIndexer` | required | As in the stock `import` |
| `license`, `collections` | none | As in the stock `import` |
| `indexationType` | `ingest.indexType` | As in the stock `import` |
| `pathtype` | `relative` | `relative` or `absolute` |
| `pathRoot` | `import.directory` | `ndk` resolves relative paths under `ndk.import.root` |
| `externalStreams` | `internalize` | `internalize`; `keep` imports the batch as the stock `import` would; `check` only verifies already imported objects |
| `dryRun` | `false` | Resolve, lock and check the batch, ingest nothing |

#### How a run works

1. **Resolve** `inputDataDir` and refuse anything outside the configured roots.
2. **Lock** the batch with `<batch>/.ndk-import.lock`, so a second run of the same batch fails straight away.
3. **Check** every FOXML: list the `ALTO`/`TEXT_OCR` file references and fail before ingesting anything if any file is missing or outside the roots. File references in other datastreams are logged as warnings and left alone.
4. **Rewrite** the FOXML into `<workDir>/<process uuid>/`, with each listed reference replaced by its content as base64 `binaryContent`. Everything else in the FOXML stays as it was; objects without such references are copied as they are.
5. **Import** the rewritten copy with the stock `Import`.
6. **Verify** that each of those datastreams is now stored as managed content and no longer points into an import root.
7. **Clean up** the rewritten copy and remove the lock. The batch itself is never changed.

After a failed import or verification, the rewritten copy stays in `workDir` (with `keepWorkDirOnFailure=true`), and the batch can be run again: objects that already exist are handled as the stock import handles them.
