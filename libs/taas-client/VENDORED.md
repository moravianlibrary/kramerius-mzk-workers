# taas client

A copy of the Java client of [tuzka-as-a-service](https://github.com/moravianlibrary/tuzka-as-a-service), `clients/java`, without its examples.

| | |
|---|---|
| Commit | `ceec979` |
| taas version | 0.9.0 |
| Client version | 0.2.0 (`cz.osdd.taas:taas-client`) |

The sources are unchanged, so fixes belong upstream. To update, copy `clients/java/src/main/java/cz/osdd/taas/client/*.java` again and update this table.

Gson is not bundled: the worker libraries load first and have Gson 2.8.6, which has everything the client uses (`JsonParser.parseString`, `fromJson` into maps).

Licensed under the Apache License 2.0: see `LICENSE.txt` and `NOTICE.txt`, copied from the same commit.
