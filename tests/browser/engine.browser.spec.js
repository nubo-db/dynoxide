import { test, expect } from "@playwright/test";

// End-to-end tests of the shipped wasm engine in a real browser: the bundled
// Worker, both .wasm, the SQLite-wasm engine and OPFS. This is the path the conformance
// suite does not exercise (it runs against the native backend), so it is the
// safety net for the preview-to-stable transition - it builds the same dist/ a
// consumer installs and runs real DynamoDB operations through EngineClient.

const MUSIC = {
  TableName: "Music",
  KeySchema: [
    { AttributeName: "artist", KeyType: "HASH" },
    { AttributeName: "song", KeyType: "RANGE" },
  ],
  AttributeDefinitions: [
    { AttributeName: "artist", AttributeType: "S" },
    { AttributeName: "song", AttributeType: "S" },
  ],
  BillingMode: "PAY_PER_REQUEST",
};

// The specs tagged @harness call ops only a --harness build has, so each
// skips against the shipping bundle, which strips them. CI builds the harness
// bundle after its shipping run and runs `--grep @harness` over it with
// DYNOXIDE_EXPECT_HARNESS set; there a missing op is a failure, not a skip, so
// that run can't pass by skipping everything.
function skipWithoutHarness(result) {
  if (result.skipped === true && process.env.DYNOXIDE_EXPECT_HARNESS) {
    throw new Error("this build has no harness ops, and DYNOXIDE_EXPECT_HARNESS says it should");
  }
  test.skip(result.skipped === true, "needs a --harness build (npm run build:wasm:harness)");
}

test.beforeEach(async ({ page }) => {
  await page.goto("/harness/engine-harness.html");
  await page.waitForFunction(() => globalThis.__HARNESS_READY__ === true);
});

test("CRUD round-trip: persists to OPFS, and a filtered scan reads more than it counts", async ({ page }) => {
  const result = await page.evaluate(async (table) => {
    const client = globalThis.dynoxide.makeClient({ name: `crud-${crypto.randomUUID()}` });
    await client.ready();
    await client.execute("CreateTable", table);
    for (const [song, genre] of [["s1", "rock"], ["s2", "jazz"], ["s3", "rock"]]) {
      await client.execute("PutItem", {
        TableName: table.TableName,
        Item: { artist: { S: "a" }, song: { S: song }, genre: { S: genre } },
      });
    }
    const query = await client.execute("Query", {
      TableName: table.TableName,
      KeyConditionExpression: "artist = :a",
      ExpressionAttributeValues: { ":a": { S: "a" } },
    });
    const scan = await client.execute("Scan", {
      TableName: table.TableName,
      FilterExpression: "genre = :g",
      ExpressionAttributeValues: { ":g": { S: "rock" } },
    });
    const out = {
      persistenceMode: client.persistenceMode,
      queryCount: query.Count,
      scanCount: scan.Count,
      scannedCount: scan.ScannedCount,
    };
    client.terminate();
    return out;
  }, MUSIC);

  expect(result.persistenceMode).toBe("opfs");
  expect(result.queryCount).toBe(3);
  expect(result.scanCount).toBe(2);
  expect(result.scannedCount).toBe(3);
});

test("a body-less op (ListTables) round-trips instead of a SerializationException (#65)", async ({ page }) => {
  const result = await page.evaluate(async (table) => {
    const client = globalThis.dynoxide.makeClient({ name: `list-${crypto.randomUUID()}` });
    await client.ready();
    await client.execute("CreateTable", table);
    // No request body: this used to stringify undefined and reject as a
    // SerializationException.
    const listed = await client.execute("ListTables");
    client.terminate();
    return listed;
  }, MUSIC);

  expect(result.TableNames).toContain(MUSIC.TableName);
});

test("data survives a reload: a fresh client on the same name sees the writes (#64)", async ({ page }) => {
  const name = `persist-${Date.now()}-${Math.floor(Math.random() * 1e6)}`;

  const firstMode = await page.evaluate(async ({ name, table }) => {
    const client = globalThis.dynoxide.makeClient({ name });
    await client.ready();
    await client.execute("CreateTable", table);
    await client.execute("PutItem", {
      TableName: table.TableName,
      Item: { artist: { S: "a" }, song: { S: "s1" } },
    });
    const mode = client.persistenceMode;
    client.terminate(); // tears down the Worker, releasing the OPFS handles
    return mode;
  }, { name, table: MUSIC });
  expect(firstMode).toBe("opfs");

  // Let the terminated Worker's OPFS handles release before re-opening.
  await page.waitForTimeout(150);

  const reopened = await page.evaluate(async ({ name, table }) => {
    const client = globalThis.dynoxide.makeClient({ name });
    await client.ready();
    const scan = await client.execute("Scan", { TableName: table.TableName });
    const out = { mode: client.persistenceMode, count: scan.Count };
    client.terminate();
    return out;
  }, { name, table: MUSIC });

  expect(reopened.mode).toBe("opfs");
  expect(reopened.count).toBe(1);
});

test("a vector index survives a reload and is still searchable from OPFS", async ({ page }) => {
  // The migration risk in one test: the vector definitions live in a column
  // added to _tables by an ALTER on open, and the shadow rows live in their own
  // table. Both have to come back after the handles are released and retaken,
  // or a browser database created today stops answering tomorrow.
  const name = `vec-${Date.now()}-${Math.floor(Math.random() * 1e6)}`;
  const VEC = {
    TableName: "Vecs",
    KeySchema: [{ AttributeName: "pk", KeyType: "HASH" }],
    AttributeDefinitions: [{ AttributeName: "pk", AttributeType: "S" }],
    BillingMode: "PAY_PER_REQUEST",
    VectorIndexes: [
      {
        IndexName: "vix",
        VectorAttribute: { AttributeName: "emb" },
        Projection: { ProjectionType: "ALL" },
        Dimensions: 3,
        DistanceFunction: "COSINE",
      },
    ],
  };

  const first = await page.evaluate(async ({ name, table }) => {
    const client = globalThis.dynoxide.makeClient({ name });
    await client.ready();
    await client.execute("CreateTable", table);
    for (const [pk, emb] of [["a", ["1", "0", "0"]], ["b", ["0", "1", "0"]]]) {
      await client.execute("PutItem", {
        TableName: table.TableName,
        Item: { pk: { S: pk }, emb: { L: emb.map((n) => ({ N: n })) } },
      });
    }
    const mode = client.persistenceMode;
    client.terminate();
    return mode;
  }, { name, table: VEC });
  expect(first).toBe("opfs");

  await page.waitForTimeout(150);

  const reopened = await page.evaluate(async ({ name, table }) => {
    const client = globalThis.dynoxide.makeClient({ name });
    await client.ready();
    const described = await client.execute("DescribeTable", {
      TableName: table.TableName,
    });
    const search = await client.execute("SearchVectors", {
      TableName: table.TableName,
      IndexName: "vix",
      SearchVector: [{ N: "1" }, { N: "0" }, { N: "0" }],
      TopK: 2,
    });
    const out = {
      mode: client.persistenceMode,
      indexName: described.Table.VectorIndexes?.[0]?.IndexName,
      indexStatus: described.Table.VectorIndexes?.[0]?.IndexStatus,
      top: search.SearchResults?.[0]?.Item?.pk?.S,
      topScore: search.SearchResults?.[0]?.Score,
      returned: search.SearchResults?.length,
    };
    client.terminate();
    return out;
  }, { name, table: VEC });

  expect(reopened.mode).toBe("opfs");
  expect(reopened.indexName).toBe("vix");
  expect(reopened.indexStatus).toBe("ACTIVE");
  // The shadow rows survived, so the search still ranks both entries and the
  // self match is still exact (COSINE is a distance, so 0).
  expect(reopened.returned).toBe(2);
  expect(reopened.top).toBe("a");
  expect(reopened.topScore).toBe(0);
});

test("a second client on a busy OPFS database fails clearly instead of silently forking to memory (#64)", async ({ page }) => {
  const result = await page.evaluate(async () => {
    const name = `busy-${crypto.randomUUID()}`;
    const a = globalThis.dynoxide.makeClient({ name });
    await a.ready(); // holds this database's OPFS sync access handles

    const b = globalThis.dynoxide.makeClient({ name });
    let bError = null;
    let bMode = null;
    try {
      await b.ready();
      bMode = b.persistenceMode; // a silent fork would land here as "memory"
    } catch (e) {
      bError = { type: e.type, message: e.message };
    }

    const aMode = a.persistenceMode;
    a.terminate();
    b.terminate();
    return { aMode, bError, bMode };
  });

  expect(result.aMode).toBe("opfs");
  // The contended second client must report the conflict, not quietly become an
  // independent in-memory store that loses its writes on reload.
  expect(result.bMode).not.toBe("memory");
  expect(result.bError).not.toBeNull();
  expect(result.bError.message).toMatch(/busy|OPFS/i);
  // A stable, dynoxide-specific type so a consumer can branch on the conflict
  // (e.g. prompt to close the other tab) rather than string-matching the message.
  expect(result.bError.type).toBe("com.dynoxide.wasm#OpfsUnavailable");
});

const TABLE_T = {
  TableName: "Reopens",
  KeySchema: [{ AttributeName: "pk", KeyType: "HASH" }],
  AttributeDefinitions: [{ AttributeName: "pk", AttributeType: "S" }],
  BillingMode: "PAY_PER_REQUEST",
};

test("a failed re-open leaves the previous database open and usable (#64)", async ({ page }) => {
  const result = await page.evaluate(async (table) => {
    const nameA = `reopenA-${crypto.randomUUID()}`;
    const nameB = `reopenB-${crypto.randomUUID()}`;

    const w1 = globalThis.dynoxide.makeRawWorker();
    await w1.open(nameA);
    await w1.execute("CreateTable", table);
    await w1.execute("PutItem", { TableName: "Reopens", Item: { pk: { S: "a1" } } });

    // A second worker holds nameB, so w1's re-open to nameB must fail busy.
    const w2 = globalThis.dynoxide.makeRawWorker();
    await w2.open(nameB);

    let reopenErr = null;
    try {
      await w1.open(nameB);
    } catch (e) {
      try {
        reopenErr = JSON.parse(e.message);
      } catch {
        reopenErr = { message: e.message };
      }
    }

    // The failed re-open must not have torn down the working nameA session.
    const scan = await w1.execute("Scan", { TableName: "Reopens" });

    w1.terminate();
    w2.terminate();
    return { reopenErr, count: scan.Count };
  }, TABLE_T);

  expect(result.reopenErr).not.toBeNull();
  expect(result.reopenErr.__type).toBe("com.dynoxide.wasm#OpfsUnavailable");
  expect(result.count).toBe(1); // the prior session survived the failed re-open
});

test("re-open keeps same-name data and frees the old database when switching names (#64)", async ({ page }) => {
  const nameA = `switchA-${Date.now()}-${Math.floor(Math.random() * 1e6)}`;
  const nameB = `switchB-${Date.now()}-${Math.floor(Math.random() * 1e6)}`;

  const out = await page.evaluate(async ({ nameA, nameB, table }) => {
    const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
    const w1 = globalThis.dynoxide.makeRawWorker();
    const d1 = await w1.open(nameA);
    await w1.execute("CreateTable", table);
    await w1.execute("PutItem", { TableName: "Reopens", Item: { pk: { S: "a1" } } });

    // Same-name re-open in one worker keeps the persisted row.
    await w1.open(nameA);
    const sameNameScan = await w1.execute("Scan", { TableName: "Reopens" });

    // Switch this worker to a different database. close(nameA) should release
    // nameA's OPFS handles, freeing it for another worker.
    await w1.open(nameB);
    await w1.execute("CreateTable", table);
    await w1.execute("PutItem", { TableName: "Reopens", Item: { pk: { S: "b1" } } });
    const bScan = await w1.execute("Scan", { TableName: "Reopens" });

    // w1 still holds nameB. A fresh worker opening nameA proves the switch
    // released nameA (a leak would leave it busy-locked). Small retry to absorb
    // any lag in the OS releasing the access handles.
    let aReopen = null;
    for (let attempt = 0; attempt < 10 && !aReopen; attempt += 1) {
      const w = globalThis.dynoxide.makeRawWorker();
      try {
        const d = await w.open(nameA);
        const scan = await w.execute("Scan", { TableName: "Reopens" });
        aReopen = { mode: d.persistenceMode, count: scan.Count };
        w.terminate();
      } catch {
        w.terminate();
        await sleep(50);
      }
    }

    w1.terminate();
    return { mode: d1.persistenceMode, sameNameCount: sameNameScan.Count, bCount: bScan.Count, aReopen };
  }, { nameA, nameB, table: TABLE_T });

  expect(out.mode).toBe("opfs");
  expect(out.sameNameCount).toBe(1); // same-name re-open kept the row
  expect(out.bCount).toBe(1); // the switched-to database is independent
  expect(out.aReopen).not.toBeNull(); // nameA was freed, not leaked-busy
  expect(out.aReopen.mode).toBe("opfs");
  expect(out.aReopen.count).toBe(1); // nameA's data persisted across the switch
});

test("the shipping worker rejects a stripped harness op as unknown (#69)", async ({ page }) => {
  // The shipping build strips the smoke/index/errors handling, so a harness op
  // sent to it falls through to the unknown-op envelope - the runtime proof that
  // the build-time strip is real, complementing build-wasm.sh's grep assertion.
  const err = await page.evaluate(async () => {
    const w = globalThis.dynoxide.makeRawWorker();
    let parsed = null;
    try {
      await w.call("smoke", {});
    } catch (e) {
      try {
        parsed = JSON.parse(e.message);
      } catch {
        parsed = { message: e.message };
      }
    }
    w.terminate();
    return parsed;
  });

  expect(err).not.toBeNull();
  expect(err.__type).toBe("com.dynoxide.wasm#UnsupportedOperation");
  expect(err.message).toMatch(/unknown op/);
});

// --- Migration to @sqlite.org/sqlite-wasm: re-proven guarantees ------------

test("OPFS persistence works with no cross-origin isolation (no COOP/COEP)", async ({ page }) => {
  // The whole reason for the SAHPool VFS: unlike the default OPFS VFS it needs
  // no SharedArrayBuffer, so it works on a page served without COOP/COEP. This
  // pins crossOriginIsolated === false while persistence still reports "opfs".
  const result = await page.evaluate(async (table) => {
    const isolated = globalThis.crossOriginIsolated;
    const client = globalThis.dynoxide.makeClient({ name: `noiso-${crypto.randomUUID()}` });
    await client.ready();
    await client.execute("CreateTable", table);
    await client.execute("PutItem", {
      TableName: table.TableName,
      Item: { artist: { S: "a" }, song: { S: "s1" } },
    });
    const scan = await client.execute("Scan", { TableName: table.TableName });
    const out = { isolated, mode: client.persistenceMode, count: scan.Count };
    client.terminate();
    return out;
  }, MUSIC);

  expect(result.isolated).toBe(false);
  expect(result.mode).toBe("opfs");
  expect(result.count).toBe(1);
});

test("persistence mode reports opfs for a persistent open and memory for an ephemeral one", async ({ page }) => {
  const result = await page.evaluate(async () => {
    const w1 = globalThis.dynoxide.makeRawWorker();
    const persistent = await w1.open(`mode-opfs-${crypto.randomUUID()}`); // ephemeral defaults false
    w1.terminate();

    const w2 = globalThis.dynoxide.makeRawWorker();
    const ephemeral = await w2.open(`mode-mem-${crypto.randomUUID()}`, true);
    w2.terminate();

    return { persistent: persistent.persistenceMode, ephemeral: ephemeral.persistenceMode };
  });

  expect(result.persistent).toBe("opfs");
  expect(result.ephemeral).toBe("memory");
});

test("a busy OPFS database recovers once the holder releases, not sticky until reload", async ({ page }) => {
  // The installer caches a failed init per VFS name, so without the bridge's
  // forceReinitIfPreviouslyFailed a once-busy name would stay busy until reload.
  // The retry here runs on the SAME worker that saw the busy failure, so a
  // success proves the cached rejection was cleared rather than replayed.
  const result = await page.evaluate(async () => {
    const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
    const name = `recover-${crypto.randomUUID()}`;

    const a = globalThis.dynoxide.makeRawWorker();
    await a.open(name); // holds this database's OPFS sync access handles

    const b = globalThis.dynoxide.makeRawWorker();
    let firstErr = null;
    try {
      await b.open(name);
    } catch (e) {
      try {
        firstErr = JSON.parse(e.message);
      } catch {
        firstErr = { message: e.message };
      }
    }

    a.terminate(); // release the handles

    let recovered = null;
    for (let attempt = 0; attempt < 20 && !recovered; attempt += 1) {
      try {
        const d = await b.open(name);
        recovered = d.persistenceMode;
      } catch {
        await sleep(50);
      }
    }
    b.terminate();
    return { firstErr, recovered };
  });

  expect(result.firstErr).not.toBeNull();
  expect(result.firstErr.__type).toBe("com.dynoxide.wasm#OpfsUnavailable");
  expect(result.recovered).toBe("opfs");
});

const BIG_N = "9007199254740993"; // 2^53 + 1: beyond f64 integer precision

test("a Number attribute beyond 2^53 round-trips bit-identical through put and read (sign-off gate)", async ({ page }) => {
  const result = await page.evaluate(async ({ table, big }) => {
    const client = globalThis.dynoxide.makeClient({ name: `bign-${crypto.randomUUID()}` });
    await client.ready();
    await client.execute("CreateTable", table);
    await client.execute("PutItem", {
      TableName: table.TableName,
      Item: { artist: { S: "a" }, song: { S: "s1" }, plays: { N: big } },
    });
    const read = await client.execute("Query", {
      TableName: table.TableName,
      KeyConditionExpression: "artist = :a",
      ExpressionAttributeValues: { ":a": { S: "a" } },
    });
    const out = { plays: read.Items[0].plays.N };
    client.terminate();
    return out;
  }, { table: MUSIC, big: BIG_N });

  // DynamoDB Numbers are arbitrary-precision decimal strings; the value must
  // come back verbatim, exactly as the native rusqlite backend returns it, with
  // no float rounding at 2^53. The SQLite-level i64 > 2^53 round-trip is proven
  // separately in the Node bridge test (js/sqlite-wasm-bridge.test.js).
  expect(result.plays).toBe(BIG_N);
});

const SEGMENTED = {
  TableName: "Segmented",
  KeySchema: [
    { AttributeName: "pk", KeyType: "HASH" },
    { AttributeName: "sk", KeyType: "RANGE" },
  ],
  AttributeDefinitions: [
    { AttributeName: "pk", AttributeType: "S" },
    { AttributeName: "sk", AttributeType: "S" },
    { AttributeName: "gpk", AttributeType: "S" },
    { AttributeName: "gsk", AttributeType: "S" },
  ],
  GlobalSecondaryIndexes: [
    {
      IndexName: "byG",
      KeySchema: [
        { AttributeName: "gpk", KeyType: "HASH" },
        { AttributeName: "gsk", KeyType: "RANGE" },
      ],
      Projection: { ProjectionType: "ALL" },
    },
  ],
  BillingMode: "PAY_PER_REQUEST",
};

test("a segmented parallel scan over a GSI returns a full scan's rows in its order", async ({ page }) => {
  // A segment of a parallel scan is a range of the digest a scan orders an
  // index by, the digest of each entry's partition key, which the index rows
  // store. So the segments, one after another, are a full scan exactly: every
  // item once, and in the same order.
  const result = await page.evaluate(async (table) => {
    const client = globalThis.dynoxide.makeClient({ name: `seg-${crypto.randomUUID()}` });
    await client.ready();
    await client.execute("CreateTable", table);
    for (let i = 0; i < 24; i += 1) {
      await client.execute("PutItem", {
        TableName: table.TableName,
        Item: { pk: { S: `p${i}` }, sk: { S: "s" }, gpk: { S: `g${i % 7}` }, gsk: { S: `k${i}` } },
      });
    }
    const keyOf = (it) => `${it.pk.S}|${it.sk.S}`;

    const full = await client.execute("Scan", { TableName: table.TableName, IndexName: "byG" });
    const fullOrder = full.Items.map(keyOf);
    const fullKeys = fullOrder.slice().sort();

    const SEG = 4;
    const segKeys = [];
    for (let s = 0; s < SEG; s += 1) {
      const part = await client.execute("Scan", {
        TableName: table.TableName,
        IndexName: "byG",
        Segment: s,
        TotalSegments: SEG,
      });
      segKeys.push(...part.Items.map(keyOf));
    }
    const out = {
      fullCount: fullKeys.length,
      dupes: segKeys.length !== new Set(segKeys).size,
      unionMatches: JSON.stringify(segKeys.slice().sort()) === JSON.stringify(fullKeys),
      orderMatches: JSON.stringify(segKeys) === JSON.stringify(fullOrder),
    };
    client.terminate();
    return out;
  }, SEGMENTED);

  expect(result.fullCount).toBe(24);
  expect(result.dupes).toBe(false); // no item is assigned to two segments
  expect(result.unionMatches).toBe(true); // the segments partition the full scan exactly
  expect(result.orderMatches).toBe(true); // and follow one another in its order
});

test("a heavy multi-table workload stays within the SAH pool without exhausting capacity", async ({ page }) => {
  // dynoxide keeps every DynamoDB table and index inside one SQLite database
  // file, so the SAH pool's slots are consumed by that file, its rollback
  // journal and SQLite temp files, not by table count. This drives a realistic
  // load (several tables, many items, a scan each) to prove the chosen
  // initialCapacity is adequate and the pool never surfaces a spurious failure.
  const result = await page.evaluate(async () => {
    const client = globalThis.dynoxide.makeClient({ name: `cap-${crypto.randomUUID()}` });
    await client.ready();
    let created = 0;
    let total = 0;
    for (let t = 0; t < 6; t += 1) {
      const TableName = `Cap${t}`;
      await client.execute("CreateTable", {
        TableName,
        KeySchema: [
          { AttributeName: "pk", KeyType: "HASH" },
          { AttributeName: "sk", KeyType: "RANGE" },
        ],
        AttributeDefinitions: [
          { AttributeName: "pk", AttributeType: "S" },
          { AttributeName: "sk", AttributeType: "S" },
        ],
        BillingMode: "PAY_PER_REQUEST",
      });
      created += 1;
      for (let i = 0; i < 20; i += 1) {
        await client.execute("PutItem", {
          TableName,
          Item: { pk: { S: `p${i % 5}` }, sk: { S: `s${i}` } },
        });
      }
      total += (await client.execute("Scan", { TableName })).Count;
    }
    client.terminate();
    return { created, total };
  });

  expect(result.created).toBe(6);
  expect(result.total).toBe(120); // 6 tables x 20 items, all readable: no capacity failure
});

// --- UpdateTable on the wasm preview ---------------------------------------

test("UpdateTable adds a GSI to a populated table and backfills the existing rows (OPFS)", async ({ page }) => {
  const result = await page.evaluate(async (table) => {
    const client = globalThis.dynoxide.makeClient({ name: `addgsi-${crypto.randomUUID()}` });
    await client.ready();
    await client.execute("CreateTable", table);
    for (const [song, genre] of [["s1", "rock"], ["s2", "jazz"], ["s3", "rock"]]) {
      await client.execute("PutItem", {
        TableName: table.TableName,
        Item: { artist: { S: "a" }, song: { S: song }, genre: { S: genre } },
      });
    }
    // The rows exist before the index does: adding the GSI must backfill them.
    await client.execute("UpdateTable", {
      TableName: table.TableName,
      AttributeDefinitions: [
        { AttributeName: "artist", AttributeType: "S" },
        { AttributeName: "song", AttributeType: "S" },
        { AttributeName: "genre", AttributeType: "S" },
      ],
      GlobalSecondaryIndexUpdates: [
        {
          Create: {
            IndexName: "GenreIndex",
            KeySchema: [{ AttributeName: "genre", KeyType: "HASH" }],
            Projection: { ProjectionType: "ALL" },
          },
        },
      ],
    });
    const q = await client.execute("Query", {
      TableName: table.TableName,
      IndexName: "GenreIndex",
      KeyConditionExpression: "genre = :g",
      ExpressionAttributeValues: { ":g": { S: "rock" } },
    });
    // The new index reports its status: dynoxide creates a GSI synchronously, so
    // it is immediately ACTIVE rather than transitioning through CREATING.
    const desc = await client.execute("DescribeTable", { TableName: table.TableName });
    const gsi = (desc.Table.GlobalSecondaryIndexes || []).find((g) => g.IndexName === "GenreIndex");
    const out = {
      mode: client.persistenceMode,
      count: q.Count,
      songs: q.Items.map((i) => i.song.S).sort(),
      indexStatus: gsi && gsi.IndexStatus,
    };
    client.terminate();
    return out;
  }, MUSIC);

  expect(result.mode).toBe("opfs");
  expect(result.count).toBe(2); // s1 and s3 were backfilled into the new index
  expect(result.songs).toEqual(["s1", "s3"]);
  // A freshly added GSI is synchronously ACTIVE, a deliberate preview divergence
  // from AWS, where the index is CREATING with a background backfill first.
  expect(result.indexStatus).toBe("ACTIVE");
});

test("UpdateTable deletes a GSI; the index stops answering and the base table survives", async ({ page }) => {
  const result = await page.evaluate(async () => {
    const client = globalThis.dynoxide.makeClient({ name: `delgsi-${crypto.randomUUID()}` });
    await client.ready();
    await client.execute("CreateTable", {
      TableName: "Music",
      KeySchema: [
        { AttributeName: "artist", KeyType: "HASH" },
        { AttributeName: "song", KeyType: "RANGE" },
      ],
      AttributeDefinitions: [
        { AttributeName: "artist", AttributeType: "S" },
        { AttributeName: "song", AttributeType: "S" },
        { AttributeName: "genre", AttributeType: "S" },
      ],
      GlobalSecondaryIndexes: [
        {
          IndexName: "GenreIndex",
          KeySchema: [{ AttributeName: "genre", KeyType: "HASH" }],
          Projection: { ProjectionType: "ALL" },
        },
      ],
      BillingMode: "PAY_PER_REQUEST",
    });
    await client.execute("PutItem", {
      TableName: "Music",
      Item: { artist: { S: "a" }, song: { S: "s1" }, genre: { S: "rock" } },
    });
    const queryGenre = () =>
      client.execute("Query", {
        TableName: "Music",
        IndexName: "GenreIndex",
        KeyConditionExpression: "genre = :g",
        ExpressionAttributeValues: { ":g": { S: "rock" } },
      });
    const before = await queryGenre();
    await client.execute("UpdateTable", {
      TableName: "Music",
      GlobalSecondaryIndexUpdates: [{ Delete: { IndexName: "GenreIndex" } }],
    });
    const baseScan = await client.execute("Scan", { TableName: "Music" });
    let indexErr = null;
    try {
      await queryGenre();
    } catch (e) {
      indexErr = e.message;
    }
    const out = { beforeCount: before.Count, baseCount: baseScan.Count, indexErr };
    client.terminate();
    return out;
  });

  expect(result.beforeCount).toBe(1);
  expect(result.baseCount).toBe(1); // the base table survives the GSI delete
  expect(result.indexErr).not.toBeNull(); // the deleted index no longer answers
});

test("UpdateTable persists deletion protection and table class, reflected by DescribeTable", async ({ page }) => {
  // Two distinct table-setting behaviours: a boolean flag and an enum class.
  const result = await page.evaluate(async (table) => {
    const client = globalThis.dynoxide.makeClient({ name: `setters-${crypto.randomUUID()}` });
    await client.ready();
    await client.execute("CreateTable", table);
    await client.execute("UpdateTable", { TableName: table.TableName, DeletionProtectionEnabled: true });
    await client.execute("UpdateTable", {
      TableName: table.TableName,
      TableClass: "STANDARD_INFREQUENT_ACCESS",
    });
    const d = await client.execute("DescribeTable", { TableName: table.TableName });
    const out = {
      deletionProtection: d.Table.DeletionProtectionEnabled,
      tableClass: d.Table.TableClassSummary && d.Table.TableClassSummary.TableClass,
    };
    client.terminate();
    return out;
  }, MUSIC);

  expect(result.deletionProtection).toBe(true);
  expect(result.tableClass).toBe("STANDARD_INFREQUENT_ACCESS");
});

test("UpdateTable switches billing mode to provisioned with its throughput, reflected by DescribeTable", async ({ page }) => {
  // The interrelated setter group: switching to PROVISIONED carries throughput,
  // which the shared handler validates and DescribeTable then reflects.
  const result = await page.evaluate(async (table) => {
    const client = globalThis.dynoxide.makeClient({ name: `billing-${crypto.randomUUID()}` });
    await client.ready();
    await client.execute("CreateTable", table); // PAY_PER_REQUEST
    await client.execute("UpdateTable", {
      TableName: table.TableName,
      BillingMode: "PROVISIONED",
      ProvisionedThroughput: { ReadCapacityUnits: 5, WriteCapacityUnits: 5 },
    });
    const d = await client.execute("DescribeTable", { TableName: table.TableName });
    const out = {
      // After a switch to PROVISIONED, DynamoDB describes the table with a
      // BillingModeSummary of PROVISIONED beside the throughput it was given
      // (tests/billing_mode_summary.rs has the observation).
      summaryMode: d.Table.BillingModeSummary && d.Table.BillingModeSummary.BillingMode,
      rcu: d.Table.ProvisionedThroughput && d.Table.ProvisionedThroughput.ReadCapacityUnits,
      wcu: d.Table.ProvisionedThroughput && d.Table.ProvisionedThroughput.WriteCapacityUnits,
    };
    client.terminate();
    return out;
  }, MUSIC);

  expect(result.summaryMode).toBe("PROVISIONED"); // the summary names the mode switched to
  expect(result.rcu).toBe(5); // the switch persisted: provisioned throughput now reflects it
  expect(result.wcu).toBe(5);
});

test("a stream records writes, reads from TRIM_HORIZON and AT_TIMESTAMP, and outlives a disable and a re-open (OPFS)", async ({ page }) => {
  const name = `streams-${crypto.randomUUID()}`;
  const result = await page.evaluate(
    async ({ name, table }) => {
      const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
      const key = (song) => ({ artist: { S: "a" }, song: { S: song } });
      const shardOf = async (exec, arn) =>
        (await exec("DescribeStream", { StreamArn: arn })).StreamDescription;
      const read = async (exec, arn, from) => {
        const shard = (await shardOf(exec, arn)).Shards[0].ShardId;
        const it = await exec("GetShardIterator", { StreamArn: arn, ShardId: shard, ...from });
        const records = await exec("GetRecords", { ShardIterator: it.ShardIterator });
        return records.Records.map((r) => `${r.eventName} ${r.dynamodb.Keys.song.S}`);
      };

      const worker = globalThis.dynoxide.makeRawWorker();
      const exec = worker.execute;
      await worker.open(name);
      await exec("CreateTable", table);
      // Written before the stream is on, so not recorded.
      await exec("PutItem", { TableName: "Music", Item: key("s0") });
      await exec("UpdateTable", {
        TableName: "Music",
        StreamSpecification: { StreamEnabled: true, StreamViewType: "NEW_AND_OLD_IMAGES" },
      });
      await exec("PutItem", { TableName: "Music", Item: key("s1") });
      await exec("UpdateItem", {
        TableName: "Music",
        Key: key("s1"),
        UpdateExpression: "SET plays = :n",
        ExpressionAttributeValues: { ":n": { N: "1" } },
      });
      await sleep(50);
      const between = Date.now() / 1000;
      await sleep(50);
      await exec("PutItem", { TableName: "Music", Item: key("s2") });
      await exec("DeleteItem", { TableName: "Music", Key: key("s1") });

      const listed = (await exec("ListStreams", { TableName: "Music" })).Streams;
      const arn = listed[0].StreamArn;
      const enabledStatus = (await shardOf(exec, arn)).StreamStatus;
      const fromStart = await read(exec, arn, { ShardIteratorType: "TRIM_HORIZON" });
      const fromBetween = await read(exec, arn, {
        ShardIteratorType: "AT_TIMESTAMP",
        Timestamp: between,
      });

      await exec("UpdateTable", { TableName: "Music", StreamSpecification: { StreamEnabled: false } });
      // Written with the stream off, so not recorded.
      await exec("PutItem", { TableName: "Music", Item: key("s3") });
      const disabledStatus = (await shardOf(exec, arn)).StreamStatus;

      // A re-open in the same Worker, then a new Worker on the same file.
      await worker.open(name);
      const afterReopen = await read(exec, arn, { ShardIteratorType: "TRIM_HORIZON" });
      worker.terminate();
      let client = null;
      for (let attempt = 0; attempt < 10 && !client; attempt += 1) {
        const c = globalThis.dynoxide.makeClient({ name });
        try {
          await c.ready();
          client = c;
        } catch {
          c.terminate();
          await sleep(50);
        }
      }
      const run = (op, request) => client.execute(op, request);
      const afterNewWorker = await read(run, arn, { ShardIteratorType: "TRIM_HORIZON" });
      const statusAfterNewWorker = (await shardOf(run, arn)).StreamStatus;
      // Turned on again after the re-open, the table gets a new stream that
      // records from then on.
      const reenabled = await run("UpdateTable", {
        TableName: "Music",
        StreamSpecification: { StreamEnabled: true, StreamViewType: "KEYS_ONLY" },
      });
      await run("PutItem", { TableName: "Music", Item: key("s4") });
      const newArn = reenabled.TableDescription.LatestStreamArn;
      const newStream = await read(run, newArn, { ShardIteratorType: "TRIM_HORIZON" });
      const allStreams = (await run("ListStreams", { TableName: "Music" })).Streams.length;
      const mode = client.persistenceMode;
      client.terminate();
      return {
        mode,
        streams: listed.length,
        enabledStatus,
        fromStart,
        fromBetween,
        disabledStatus,
        afterReopen,
        afterNewWorker,
        statusAfterNewWorker,
        newArnDiffers: newArn !== arn,
        newStream,
        allStreams,
      };
    },
    { name, table: MUSIC },
  );

  expect(result.mode).toBe("opfs");
  expect(result.streams).toBe(1);
  expect(result.enabledStatus).toBe("ENABLED");
  const recorded = ["INSERT s1", "MODIFY s1", "INSERT s2", "REMOVE s1"];
  expect(result.fromStart).toEqual(recorded);
  expect(result.fromBetween).toEqual(["INSERT s2", "REMOVE s1"]);
  expect(result.disabledStatus).toBe("DISABLED");
  expect(result.afterReopen).toEqual(recorded);
  expect(result.afterNewWorker).toEqual(recorded);
  expect(result.statusAfterNewWorker).toBe("DISABLED");
  expect(result.newArnDiffers).toBe(true);
  expect(result.newStream).toEqual(["INSERT s4"]);
  expect(result.allStreams).toBe(2);
});

test("time to live is configured and described, and expired items stay until something sweeps", async ({ page }) => {
  const result = await page.evaluate(async (table) => {
    const client = globalThis.dynoxide.makeClient({ name: `ttl-${crypto.randomUUID()}` });
    await client.ready();
    await client.execute("CreateTable", table);
    const before = await client.execute("DescribeTimeToLive", { TableName: "Music" });
    const updated = await client.execute("UpdateTimeToLive", {
      TableName: "Music",
      TimeToLiveSpecification: { AttributeName: "expires", Enabled: true },
    });
    const after = await client.execute("DescribeTimeToLive", { TableName: "Music" });
    // Expired an hour ago.
    const expired = String(Math.floor(Date.now() / 1000) - 3600);
    await client.execute("PutItem", {
      TableName: "Music",
      Item: { artist: { S: "a" }, song: { S: "old" }, expires: { N: expired } },
    });
    const got = await client.execute("GetItem", {
      TableName: "Music",
      Key: { artist: { S: "a" }, song: { S: "old" } },
    });
    client.terminate();
    return {
      before: before.TimeToLiveDescription,
      updated: updated.TimeToLiveSpecification,
      after: after.TimeToLiveDescription,
      stillThere: got.Item?.song?.S ?? null,
    };
  }, MUSIC);

  expect(result.before).toEqual({ TimeToLiveStatus: "DISABLED" });
  expect(result.updated).toEqual({ AttributeName: "expires", Enabled: true });
  expect(result.after).toEqual({ AttributeName: "expires", TimeToLiveStatus: "ENABLED" });
  expect(result.stillThere).toBe("old");
});

test("forms DynamoDB reads by position are read, and an array body is refused", async ({ page }) => {
  // DynamoDB reads a BatchWriteItem PutRequest given as [Item] and a Query
  // condition given as [AttributeValueList, ComparisonOperator], and refuses a
  // request body that is an array with a SerializationException.
  const result = await page.evaluate(async () => {
    const client = globalThis.dynoxide.makeClient({ name: `arrays-${crypto.randomUUID()}` });
    await client.ready();
    await client.execute("CreateTable", {
      TableName: "Arrays",
      KeySchema: [{ AttributeName: "pk", KeyType: "HASH" }],
      AttributeDefinitions: [{ AttributeName: "pk", AttributeType: "S" }],
      BillingMode: "PAY_PER_REQUEST",
    });
    const written = await client.execute("BatchWriteItem", {
      RequestItems: { Arrays: [{ PutRequest: [{ pk: { S: "a" }, x: { N: "1" } }] }] },
    });
    const query = await client.execute("Query", {
      TableName: "Arrays",
      KeyConditions: { pk: [[{ S: "a" }], "EQ"] },
    });
    let refused = null;
    try {
      await client.execute("PutItem", ["Arrays", { pk: { S: "b" } }]);
    } catch (e) {
      refused = e.type;
    }
    client.terminate();
    return { unprocessed: written.UnprocessedItems, items: query.Items, refused };
  });

  expect(result.unprocessed).toEqual({});
  expect(result.items).toEqual([{ pk: { S: "a" }, x: { N: "1" } }]);
  expect(result.refused).toBe("com.amazon.coral.service#SerializationException");
});

test("a GSI added to a populated table survives a reload (OPFS)", async ({ page }) => {
  const name = `addgsi-persist-${Date.now()}-${Math.floor(Math.random() * 1e6)}`;

  await page.evaluate(async ({ name, table }) => {
    const client = globalThis.dynoxide.makeClient({ name });
    await client.ready();
    await client.execute("CreateTable", table);
    await client.execute("PutItem", {
      TableName: table.TableName,
      Item: { artist: { S: "a" }, song: { S: "s1" }, genre: { S: "rock" } },
    });
    await client.execute("UpdateTable", {
      TableName: table.TableName,
      AttributeDefinitions: [
        { AttributeName: "artist", AttributeType: "S" },
        { AttributeName: "song", AttributeType: "S" },
        { AttributeName: "genre", AttributeType: "S" },
      ],
      GlobalSecondaryIndexUpdates: [
        {
          Create: {
            IndexName: "GenreIndex",
            KeySchema: [{ AttributeName: "genre", KeyType: "HASH" }],
            Projection: { ProjectionType: "ALL" },
          },
        },
      ],
    });
    client.terminate();
  }, { name, table: MUSIC });

  await page.waitForTimeout(150);

  const reopened = await page.evaluate(async ({ name }) => {
    const client = globalThis.dynoxide.makeClient({ name });
    await client.ready();
    const q = await client.execute("Query", {
      TableName: "Music",
      IndexName: "GenreIndex",
      KeyConditionExpression: "genre = :g",
      ExpressionAttributeValues: { ":g": { S: "rock" } },
    });
    const out = { mode: client.persistenceMode, count: q.Count };
    client.terminate();
    return out;
  }, { name });

  expect(reopened.mode).toBe("opfs");
  expect(reopened.count).toBe(1); // the backfilled index persisted across reload
});

test("an overwrite and a delete keep GSI and LSI in step with the fan-out batched over the bridge", async ({ page }) => {
  // Each indexed write and delete maintains its GSI and LSI through one batched
  // bridge crossing (apply_index_writes -> exec_script). This proves the batched
  // delete-then-insert (overwrite) and the batched delete-only (delete) fan-outs
  // are correct end to end on OPFS, not just in the Node bridge test.
  const result = await page.evaluate(async () => {
    const client = globalThis.dynoxide.makeClient({ name: `fanout-${crypto.randomUUID()}` });
    await client.ready();
    await client.execute("CreateTable", {
      TableName: "Fanout",
      KeySchema: [
        { AttributeName: "pk", KeyType: "HASH" },
        { AttributeName: "sk", KeyType: "RANGE" },
      ],
      AttributeDefinitions: [
        { AttributeName: "pk", AttributeType: "S" },
        { AttributeName: "sk", AttributeType: "S" },
        { AttributeName: "gpk", AttributeType: "S" },
        { AttributeName: "lsk", AttributeType: "S" },
      ],
      GlobalSecondaryIndexes: [
        {
          IndexName: "byG",
          KeySchema: [{ AttributeName: "gpk", KeyType: "HASH" }],
          Projection: { ProjectionType: "ALL" },
        },
      ],
      LocalSecondaryIndexes: [
        {
          IndexName: "byL",
          KeySchema: [
            { AttributeName: "pk", KeyType: "HASH" },
            { AttributeName: "lsk", KeyType: "RANGE" },
          ],
          Projection: { ProjectionType: "ALL" },
        },
      ],
      BillingMode: "PAY_PER_REQUEST",
    });

    const put = (gpk, lsk) =>
      client.execute("PutItem", {
        TableName: "Fanout",
        Item: { pk: { S: "p1" }, sk: { S: "s1" }, gpk: { S: gpk }, lsk: { S: lsk } },
      });
    const queryGsi = (gpk) =>
      client.execute("Query", {
        TableName: "Fanout",
        IndexName: "byG",
        KeyConditionExpression: "gpk = :g",
        ExpressionAttributeValues: { ":g": { S: gpk } },
      });
    const queryLsi = () =>
      client.execute("Query", {
        TableName: "Fanout",
        IndexName: "byL",
        KeyConditionExpression: "pk = :p",
        ExpressionAttributeValues: { ":p": { S: "p1" } },
      });

    await put("g1", "l1");
    const g1Initial = (await queryGsi("g1")).Count;
    const lsiInitial = (await queryLsi()).Items.map((i) => i.lsk.S);

    // Overwrite with changed index keys: the batched delete-then-insert must
    // drop the stale index entries and write the new ones in one crossing.
    await put("g2", "l2");
    const g1AfterOverwrite = (await queryGsi("g1")).Count;
    const g2AfterOverwrite = (await queryGsi("g2")).Count;
    const lsiAfterOverwrite = (await queryLsi()).Items.map((i) => i.lsk.S);

    // Delete: the batched delete-only fan-out must clear both indexes.
    await client.execute("DeleteItem", {
      TableName: "Fanout",
      Key: { pk: { S: "p1" }, sk: { S: "s1" } },
    });
    const g2AfterDelete = (await queryGsi("g2")).Count;
    const lsiAfterDelete = (await queryLsi()).Count;

    const out = {
      mode: client.persistenceMode,
      g1Initial,
      lsiInitial,
      g1AfterOverwrite,
      g2AfterOverwrite,
      lsiAfterOverwrite,
      g2AfterDelete,
      lsiAfterDelete,
    };
    client.terminate();
    return out;
  });

  expect(result.mode).toBe("opfs");
  expect(result.g1Initial).toBe(1); // the put landed in the GSI
  expect(result.lsiInitial).toEqual(["l1"]); // and in the LSI
  expect(result.g1AfterOverwrite).toBe(0); // stale GSI entry deleted in the batch
  expect(result.g2AfterOverwrite).toBe(1); // new GSI entry inserted in the same batch
  expect(result.lsiAfterOverwrite).toEqual(["l2"]); // LSI re-pointed, no stale row left
  expect(result.g2AfterDelete).toBe(0); // delete-path fan-out cleared the GSI
  expect(result.lsiAfterDelete).toBe(0); // and the LSI
});

test("PartiQL round-trips against OPFS and survives a worker restart", async ({ page }) => {
  const result = await page.evaluate(async (table) => {
    const name = `partiql-${crypto.randomUUID()}`;
    const first = globalThis.dynoxide.makeClient({ name });
    await first.ready();
    await first.execute("CreateTable", table);

    const statement = async (Statement, Parameters) =>
      first.execute("ExecuteStatement", Parameters ? { Statement, Parameters } : { Statement });

    await statement(
      `INSERT INTO "Music" VALUE {'artist': ?, 'song': ?, 'plays': 1}`,
      [{ S: "a" }, { S: "s1" }],
    );
    await statement(`UPDATE "Music" SET plays = 4 WHERE artist = 'a' AND song = 's1'`);
    const selected = await statement(`SELECT * FROM "Music" WHERE artist = 'a' AND song = 's1'`);

    const capabilities = first.capabilities;
    first.terminate();

    // A second worker on the same OPFS database must see the committed rows.
    const second = globalThis.dynoxide.makeClient({ name });
    await second.ready();
    const afterRestart = await second.execute(
      "ExecuteStatement",
      { Statement: `SELECT * FROM "Music" WHERE artist = 'a' AND song = 's1'` },
    );
    await second.execute("ExecuteStatement", {
      Statement: `DELETE FROM "Music" WHERE artist = 'a' AND song = 's1'`,
    });
    const afterDelete = await second.execute("ExecuteStatement", {
      Statement: `SELECT * FROM "Music" WHERE artist = 'a' AND song = 's1'`,
    });
    second.terminate();

    return {
      plays: selected.Items[0].plays.N,
      playsAfterRestart: afterRestart.Items[0].plays.N,
      remaining: afterDelete.Items.length,
      capabilities,
    };
  }, MUSIC);

  expect(result.plays).toBe("4");
  expect(result.playsAfterRestart).toBe("4"); // the OPFS commit survived the restart
  expect(result.remaining).toBe(0);
  // Positive feature detection: a client hides what the engine does not list.
  expect(result.capabilities).toEqual(
    expect.arrayContaining(["ExecuteStatement", "BatchExecuteStatement", "ExecuteTransaction"]),
  );
});

test("a cancelled PartiQL transaction unwinds every statement it had applied", async ({ page }) => {
  const result = await page.evaluate(async (table) => {
    const client = globalThis.dynoxide.makeClient({ name: `txn-${crypto.randomUUID()}` });
    await client.ready();
    await client.execute("CreateTable", table);
    await client.execute("ExecuteStatement", {
      Statement: `INSERT INTO "Music" VALUE {'artist': 'a', 'song': 'taken'}`,
    });

    // The second statement collides, so the first must not survive. Proves the
    // bridge's ROLLBACK genuinely unwinds a write already made against OPFS.
    let cancelled = null;
    try {
      await client.execute("ExecuteTransaction", {
        TransactStatements: [
          { Statement: `INSERT INTO "Music" VALUE {'artist': 'a', 'song': 'fresh'}` },
          { Statement: `INSERT INTO "Music" VALUE {'artist': 'a', 'song': 'taken'}` },
        ],
      });
    } catch (e) {
      cancelled = { type: e.type, reasons: JSON.parse(e.envelope).CancellationReasons };
    }

    const survivors = await client.execute("ExecuteStatement", {
      Statement: `SELECT * FROM "Music" WHERE artist = 'a' AND song = 'fresh'`,
    });
    client.terminate();
    return { cancelled, survivors: survivors.Items.length };
  }, MUSIC);

  expect(result.cancelled).not.toBeNull();
  expect(result.cancelled.type).toMatch(/TransactionCanceledException$/);
  // Per-statement reasons keep their positions: the collision is the second.
  expect(result.cancelled.reasons.map((r) => r.Code)).toEqual(["None", "DuplicateItem"]);
  expect(result.survivors).toBe(0);
});

test("a repeated ClientRequestToken does not apply the transaction twice", async ({ page }) => {
  // Guard-scope dependent by design: the engine holds the backend lock for a
  // whole dispatch, so the second call queues and replays the first result. If
  // that scope is ever narrowed this test moves, because the second call would
  // instead meet a live claim in the idempotency cache.
  const result = await page.evaluate(async (table) => {
    const client = globalThis.dynoxide.makeClient({ name: `token-${crypto.randomUUID()}` });
    await client.ready();
    await client.execute("CreateTable", table);

    // A statement that cannot succeed twice, so a double-apply is observable
    // as a cancellation rather than needing a counter the page cannot see.
    const request = {
      TransactStatements: [
        { Statement: `INSERT INTO "Music" VALUE {'artist': 'a', 'song': 'once'}` },
      ],
      ClientRequestToken: "same-token",
    };

    // Fire both without awaiting the first, so they overlap in the worker.
    const settled = await Promise.allSettled([
      client.execute("ExecuteTransaction", request),
      client.execute("ExecuteTransaction", request),
    ]);

    // Control: the same statements under a different token must collide, which
    // is what shows the token is the reason the pair above did not.
    let control = null;
    try {
      await client.execute("ExecuteTransaction", {
        ...request,
        ClientRequestToken: "other-token",
      });
    } catch (e) {
      control = e.type;
    }

    const rows = await client.execute("ExecuteStatement", {
      Statement: `SELECT * FROM "Music" WHERE artist = 'a' AND song = 'once'`,
    });
    client.terminate();
    return {
      statuses: settled.map((s) => s.status),
      values: settled.map((s) => s.value),
      control,
      rows: rows.Items.length,
    };
  }, MUSIC);

  expect(result.statuses).toEqual(["fulfilled", "fulfilled"]);
  // The replay is the first call's response, not an empty stand-in.
  expect(result.values[1]).toEqual(result.values[0]);
  expect(result.control).toMatch(/TransactionCanceledException$/);
  expect(result.rows).toBe(1);
});

test("a multi-attribute GSI an earlier version wrote is rebuilt when the database opens (OPFS)", { tag: "@harness" }, async ({ page }) => {
  // The fixture (a --harness op) writes the index the way versions before
  // schema 10 did: keyed on its first sort key attribute, with the item that has
  // no `b` included, and the database marked as schema 9. Opening it through the
  // engine must rebuild the index, so the Query sorts on `a` then `b` and leaves
  // item 3 out. Without the rebuild it returns 1, 2, 3.
  //
  // The shipping bundle strips harness ops, so this runs against a harness build
  // (npm run build:wasm:harness) and skips against the shipping one. CI runs it
  // in a second pass over a harness build.
  // The rebuild itself is shared with the native backend, whose migration test
  // runs everywhere; what this adds is the wasm open path that triggers it.
  const result = await page.evaluate(async () => {
    const raw = globalThis.dynoxide.makeRawWorker();
    let fixture;
    try {
      fixture = JSON.parse(await raw.call("legacyGsi"));
    } catch (e) {
      raw.terminate();
      if (/UnsupportedOperation/.test(e.message)) return { skipped: true };
      throw e;
    }
    raw.terminate();

    const client = globalThis.dynoxide.makeClient({ name: "dynoxide-legacy-gsi.db" });
    await client.ready();
    const query = await client.execute("Query", {
      TableName: "LegacyGsi",
      IndexName: "byKey",
      KeyConditionExpression: "h = :h",
      ExpressionAttributeValues: { ":h": { S: "x" } },
    });
    client.terminate();
    return { fixture, pks: query.Items.map((i) => i.pk.S) };
  });

  skipWithoutHarness(result);
  expect(result.fixture.legacy_rows).toBe(3);
  expect(result.pks).toEqual(["2", "1"]);
});

test("a database from before 1.9.0 gives a half-created table names of its own when it opens (OPFS)", { tag: "@harness" }, async ({ page }) => {
  // The fixture (a --harness op) writes the shape a build before 1.9.0 left
  // after a CreateTable before 1.8.1 failed half way: `_tables` without the
  // physical name columns, schema version 12, `Users` with three items and a
  // GSI, and a `users` row with no SQLite table of its own. SQLite compares
  // table names ignoring case, so until the open gives `users` tables of its
  // own, its reads reach `Users`. Opening it through the engine must leave
  // `Users` as it was and give `users` empty tables.
  //
  // Like the GSI rebuild test above, this needs a harness build and skips
  // against the shipping one.
  const result = await page.evaluate(async () => {
    const raw = globalThis.dynoxide.makeRawWorker();
    let fixture;
    try {
      fixture = JSON.parse(await raw.call("pre19Names"));
    } catch (e) {
      raw.terminate();
      if (/UnsupportedOperation/.test(e.message)) return { skipped: true };
      throw e;
    }
    raw.terminate();

    const client = globalThis.dynoxide.makeClient({ name: "dynoxide-pre-19-names.db" });
    await client.ready();
    const values = (items) => items.map((i) => i.v.S).sort();
    const scan = async (table) => values((await client.execute("Scan", { TableName: table })).Items);
    const byG = async (table) =>
      values(
        (
          await client.execute("Query", {
            TableName: table,
            IndexName: "byG",
            KeyConditionExpression: "g = :g",
            ExpressionAttributeValues: { ":g": { S: "x" } },
          })
        ).Items,
      );
    const before = {
      upper: await scan("Users"),
      upperByG: await byG("Users"),
      lower: await scan("users"),
      lowerByG: await byG("users"),
    };
    await client.execute("PutItem", {
      TableName: "users",
      Item: { pk: { S: "k0" }, g: { S: "x" }, v: { S: "lower" } },
    });
    const after = {
      upper: await scan("Users"),
      lower: await scan("users"),
      lowerByG: await byG("users"),
    };
    client.terminate();
    return { fixture, before, after };
  });

  skipWithoutHarness(result);
  const users = ["Users k0", "Users k1", "Users k2"];
  expect(result.fixture.items).toBe(3);
  expect(result.before).toEqual({ upper: users, upperByG: users, lower: [], lowerByG: [] });
  expect(result.after).toEqual({ upper: users, lower: ["lower"], lowerByG: ["lower"] });
});

test("a listed table whose SQLite table is gone is not found, and the reply names no SQLite table (OPFS)", { tag: "@harness" }, async ({ page }) => {
  // The fixture (a --harness op) lists `Gone` under an encoded name with no
  // SQLite table behind it. GetItem must answer as for a table that isn't
  // there, and the error must not carry the encoded name.
  const result = await page.evaluate(async () => {
    const raw = globalThis.dynoxide.makeRawWorker();
    let fixture;
    try {
      fixture = JSON.parse(await raw.call("missingTable"));
    } catch (e) {
      raw.terminate();
      if (/UnsupportedOperation/.test(e.message)) return { skipped: true };
      throw e;
    }
    raw.terminate();

    const client = globalThis.dynoxide.makeClient({ name: "dynoxide-missing-table.db" });
    await client.ready();
    let error = null;
    try {
      await client.execute("GetItem", { TableName: "Gone", Key: { pk: { S: "k0" } } });
    } catch (e) {
      error = { type: e.type, message: e.message };
    }
    client.terminate();
    return { fixture, error };
  });

  skipWithoutHarness(result);
  expect(result.fixture.physicalName).toMatch(/^t::/);
  expect(result.error).not.toBeNull();
  expect(result.error.type).toContain("ResourceNotFoundException");
  expect(JSON.stringify(result.error)).not.toContain("t::");
});

test("a table and its GSI made over the bridge each get the index a scan reads them by (OPFS)", { tag: "@harness" }, async ({ page }) => {
  // Creating a table or an index table sends two statements over the bridge:
  // the table, then the index a Scan reads it in order by. A scan works
  // without that index, only sorting as it reads, so this checks that both
  // landed. The `index` op (a --harness op) makes the table and a GSI through
  // the backend and reports what it finds. Skips against the shipping build.
  const result = await page.evaluate(async () => {
    const raw = globalThis.dynoxide.makeRawWorker();
    try {
      return JSON.parse(await raw.call("index"));
    } catch (e) {
      if (/UnsupportedOperation/.test(e.message)) return { skipped: true };
      throw e;
    } finally {
      raw.terminate();
    }
  });

  skipWithoutHarness(result);
  expect(result.seg_union).toBe(result.base_scan);
  expect(result.scan_order_indexes).toBe(2);
});

test("index tables an earlier version wrote gain the tie digest when the database opens (OPFS)", { tag: "@harness" }, async ({ page }) => {
  // The fixture (a --harness op) leaves a table whose local and global index
  // tables are laid out as versions before the tie digest made them: no
  // column for the digest that orders rows sharing an index key, and the
  // schema version of the release before. Each holds 1,106 rows, more than
  // the copy reads at a time. Opening it through the engine must copy both
  // into the new layout, so the six `tie` rows come back in the order
  // DynamoDB returned them (Query in both directions, eu-west-2 and us-east-1,
  // 5 November 2026) and not in table key order, which is row-a to row-f.
  //
  // Like the multi-attribute fixture above, this needs a harness build and
  // skips against the shipping one.
  test.setTimeout(120_000);
  const result = await page.evaluate(async () => {
    const raw = globalThis.dynoxide.makeRawWorker();
    let fixture;
    try {
      fixture = JSON.parse(await raw.call("legacyTieOrder"));
    } catch (e) {
      raw.terminate();
      if (/UnsupportedOperation/.test(e.message)) return { skipped: true };
      throw e;
    }
    raw.terminate();

    const client = globalThis.dynoxide.makeClient({ name: "dynoxide-legacy-tie.db" });
    await client.ready();
    const sortKeys = async (index, condition, values, forward) => {
      const out = [];
      let start;
      do {
        const page = await client.execute("Query", {
          TableName: "LegacyTies",
          IndexName: index,
          KeyConditionExpression: condition,
          ExpressionAttributeValues: values,
          ScanIndexForward: forward,
          ...(start ? { ExclusiveStartKey: start } : {}),
        });
        out.push(...page.Items.map((i) => i.sk.S));
        start = page.LastEvaluatedKey;
      } while (start);
      return out;
    };
    const local = (pk) => ["l-all", "pk = :p AND l = :l", { ":p": { S: pk }, ":l": { S: "t" } }];
    const global = (g) => ["g-all", "g = :g AND l = :l", { ":g": { S: g }, ":l": { S: "t" } }];
    const read = {
      local: await sortKeys(...local("tie"), true),
      localBackwards: await sortKeys(...local("tie"), false),
      global: await sortKeys(...global("tie"), true),
      globalBackwards: await sortKeys(...global("tie"), false),
      localFill: await sortKeys(...local("fill"), true),
      globalFill: await sortKeys(...global("fill"), true),
    };
    // A write to both indexes, which a table left without the column refuses.
    await client.execute("PutItem", {
      TableName: "LegacyTies",
      Item: { pk: { S: "tie" }, sk: { S: "row-g" }, l: { S: "u" }, g: { S: "tie" } },
    });
    client.terminate();

    const again = globalThis.dynoxide.makeRawWorker();
    const check = JSON.parse(await again.call("legacyTieOrderCheck"));
    again.terminate();
    return { fixture, read, check };
  });

  skipWithoutHarness(result);
  expect(result.fixture).toEqual({
    rows: 1106,
    index_tables_without_digest: 2,
    items_with_short_digest: 1106,
  });
  const local = ["row-b", "row-a", "row-c", "row-f", "row-d", "row-e"];
  const global = ["row-a", "row-f", "row-b", "row-e", "row-d", "row-c"];
  expect(result.read.local).toEqual(local);
  expect(result.read.localBackwards).toEqual([...local].reverse());
  expect(result.read.global).toEqual(global);
  expect(result.read.globalBackwards).toEqual([...global].reverse());
  // Every filler row was carried over, in the order the rule gives.
  expect(result.read.localFill).toHaveLength(1100);
  expect(new Set(result.read.localFill).size).toBe(1100);
  expect(result.read.localFill.slice(0, 5)).toEqual(result.check.local_fill_first);
  expect(result.read.globalFill).toHaveLength(1100);
  expect(new Set(result.read.globalFill).size).toBe(1100);
  expect(result.read.globalFill.slice(0, 5)).toEqual(result.check.global_fill_first);
  expect(result.check.local_fill_first).not.toEqual(["f0000", "f0001", "f0002", "f0003", "f0004"]);

  expect(result.check.version_is_current).toBe(true);
  expect(result.check.index_tables_with_digest).toBe(2);
  // Every item holds the whole digest of its key, the one written after the
  // open included.
  expect(result.check.items).toBe(1107);
  expect(result.check.items_with_full_digest).toBe(1107);
  // The row written after the open is in both.
  expect(result.check.index_rows).toEqual([1107, 1107]);
  for (const table of result.check.index_tables) {
    expect(result.check.names).toContain(`${table}::base_key`);
  }
  expect(result.check.names.filter((name) => name.includes("before_tie_order"))).toEqual([]);
  // The open went on through every later step, the stream records index's
  // included.
  expect(result.check.names).toContain("_dynoxide::stream_records::by_table");
});

// Backups, point-in-time recovery, tags, TransactWriteItems and strict
// timing, through the shipped Worker against OPFS.

const ITEMS = {
  TableName: "Items",
  KeySchema: [{ AttributeName: "pk", KeyType: "HASH" }],
  AttributeDefinitions: [{ AttributeName: "pk", AttributeType: "S" }],
  BillingMode: "PAY_PER_REQUEST",
};

test("a backup restores to a new table holding the items it was made with (OPFS)", async ({ page }) => {
  const result = await page.evaluate(async (table) => {
    const client = globalThis.dynoxide.makeClient({ name: `backup-${crypto.randomUUID()}` });
    await client.ready();
    await client.execute("CreateTable", table);
    for (const pk of ["a", "b"]) {
      await client.execute("PutItem", { TableName: "Items", Item: { pk: { S: pk }, v: { N: "1" } } });
    }
    const created = await client.execute("CreateBackup", { TableName: "Items", BackupName: "first" });
    const arn = created.BackupDetails.BackupArn;
    // Written after the backup, so the restore must not hold it.
    await client.execute("PutItem", { TableName: "Items", Item: { pk: { S: "c" }, v: { N: "1" } } });
    const described = await client.execute("DescribeBackup", { BackupArn: arn });
    const listed = await client.execute("ListBackups", { TableName: "Items" });
    await client.execute("RestoreTableFromBackup", { TargetTableName: "Restored", BackupArn: arn });
    const scan = await client.execute("Scan", { TableName: "Restored" });
    const deleted = await client.execute("DeleteBackup", { BackupArn: arn });
    const out = {
      mode: client.persistenceMode,
      createdStatus: created.BackupDetails.BackupStatus,
      describedStatus: described.BackupDescription.BackupDetails.BackupStatus,
      listed: listed.BackupSummaries.map((s) => s.BackupName),
      restored: scan.Items.map((i) => i.pk.S).sort(),
      deletedStatus: deleted.BackupDescription.BackupDetails.BackupStatus,
    };
    client.terminate();
    return out;
  }, ITEMS);

  expect(result.mode).toBe("opfs");
  expect(result.createdStatus).toBe("CREATING");
  expect(result.describedStatus).toBe("AVAILABLE");
  expect(result.listed).toEqual(["first"]);
  expect(result.restored).toEqual(["a", "b"]);
  expect(result.deletedStatus).toBe("DELETED");
});

// Turn recovery on, write v1, note a time, write v2, and return that time.
// Recovery's earliest restorable time is the second it was turned on, so the
// first write waits past it.
async function writeAroundATime(client) {
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
  await client.execute("UpdateContinuousBackups", {
    TableName: "Items",
    PointInTimeRecoverySpecification: { PointInTimeRecoveryEnabled: true },
  });
  await sleep(1100);
  await client.execute("PutItem", { TableName: "Items", Item: { pk: { S: "k" }, v: { N: "1" } } });
  await sleep(600);
  const between = Date.now() / 1000;
  await sleep(600);
  return between;
}

test("a point-in-time restore to a time between two writes holds the first (OPFS)", async ({ page }) => {
  const result = await page.evaluate(
    async ({ table, writeAroundATime }) => {
      const client = globalThis.dynoxide.makeClient({ name: `pitr-${crypto.randomUUID()}` });
      await client.ready();
      await client.execute("CreateTable", table);
      // eslint-disable-next-line no-new-func
      const around = new Function(`return (${writeAroundATime})`)();
      const between = await around(client);
      await client.execute("PutItem", { TableName: "Items", Item: { pk: { S: "k" }, v: { N: "2" } } });
      const status = await client.execute("DescribeContinuousBackups", { TableName: "Items" });
      await client.execute("RestoreTableToPointInTime", {
        SourceTableName: "Items",
        TargetTableName: "Then",
        RestoreDateTime: between,
      });
      const then = await client.execute("GetItem", { TableName: "Then", Key: { pk: { S: "k" } } });
      const now = await client.execute("GetItem", { TableName: "Items", Key: { pk: { S: "k" } } });
      client.terminate();
      return {
        pitr: status.ContinuousBackupsDescription.PointInTimeRecoveryDescription
          .PointInTimeRecoveryStatus,
        then: then.Item.v.N,
        now: now.Item.v.N,
      };
    },
    { table: ITEMS, writeAroundATime: writeAroundATime.toString() },
  );

  expect(result.pitr).toBe("ENABLED");
  expect(result.then).toBe("1");
  expect(result.now).toBe("2");
});

test("a table with recovery on stays writable and journalled after the database is re-opened (OPFS)", async ({ page }) => {
  // Every connection the bridge opens registers dynoxide_journal_ms(), which
  // the journal's triggers call. A connection without it would refuse the
  // write after each re-open below.
  const name = `pitr-reopen-${crypto.randomUUID()}`;
  const result = await page.evaluate(
    async ({ name, table, writeAroundATime }) => {
      const worker = globalThis.dynoxide.makeRawWorker();
      await worker.open(name);
      await worker.execute("CreateTable", table);
      // eslint-disable-next-line no-new-func
      const around = new Function(`return (${writeAroundATime})`)();
      const between = await around(worker);

      // A re-open in the same Worker.
      await worker.open(name);
      await worker.execute("PutItem", { TableName: "Items", Item: { pk: { S: "k" }, v: { N: "2" } } });
      worker.terminate();

      // A new Worker on the same file, as a reload makes.
      let client = null;
      for (let attempt = 0; attempt < 10 && !client; attempt += 1) {
        const c = globalThis.dynoxide.makeClient({ name });
        try {
          await c.ready();
          client = c;
        } catch {
          c.terminate();
          await new Promise((r) => setTimeout(r, 50));
        }
      }
      await client.execute("PutItem", { TableName: "Items", Item: { pk: { S: "k" }, v: { N: "3" } } });
      await client.execute("RestoreTableToPointInTime", {
        SourceTableName: "Items",
        TargetTableName: "Then",
        RestoreDateTime: between,
      });
      const then = await client.execute("GetItem", { TableName: "Then", Key: { pk: { S: "k" } } });
      const now = await client.execute("GetItem", { TableName: "Items", Key: { pk: { S: "k" } } });
      const mode = client.persistenceMode;
      client.terminate();
      return { mode, then: then.Item.v.N, now: now.Item.v.N };
    },
    { name, table: ITEMS, writeAroundATime: writeAroundATime.toString() },
  );

  expect(result.mode).toBe("opfs");
  expect(result.then).toBe("1");
  expect(result.now).toBe("3");
});

test("tags set on CreateTable and by TagResource are listed, and UntagResource removes them", async ({ page }) => {
  const result = await page.evaluate(async (table) => {
    const client = globalThis.dynoxide.makeClient({ name: `tags-${crypto.randomUUID()}` });
    await client.ready();
    const created = await client.execute("CreateTable", {
      ...table,
      Tags: [{ Key: "team", Value: "a" }],
    });
    const arn = created.TableDescription.TableArn;
    const first = await client.execute("ListTagsOfResource", { ResourceArn: arn });
    await client.execute("TagResource", { ResourceArn: arn, Tags: [{ Key: "env", Value: "dev" }] });
    await client.execute("UntagResource", { ResourceArn: arn, TagKeys: ["team"] });
    const last = await client.execute("ListTagsOfResource", { ResourceArn: arn });
    client.terminate();
    return { first: first.Tags, last: last.Tags };
  }, ITEMS);

  expect(result.first).toEqual([{ Key: "team", Value: "a" }]);
  expect(result.last).toEqual([{ Key: "env", Value: "dev" }]);
});

test("TransactWriteItems cancels whole on a failed condition and replays a ClientRequestToken", async ({ page }) => {
  const result = await page.evaluate(async (table) => {
    const client = globalThis.dynoxide.makeClient({ name: `twi-${crypto.randomUUID()}` });
    await client.ready();
    await client.execute("CreateTable", table);
    const put = (pk, condition) => ({
      Put: {
        TableName: "Items",
        Item: { pk: { S: pk } },
        ...(condition ? { ConditionExpression: condition } : {}),
      },
    });

    let cancelled = null;
    try {
      await client.execute("TransactWriteItems", {
        TransactItems: [put("a"), put("b", "attribute_exists(pk)")],
      });
    } catch (e) {
      const reasons = JSON.parse(e.envelope).CancellationReasons;
      cancelled = { type: e.type, reasons: reasons?.map((r) => r.Code) };
    }
    const afterCancel = (await client.execute("Scan", { TableName: "Items" })).Count;

    const tokened = { TransactItems: [put("c")], ClientRequestToken: "once" };
    const first = await client.execute("TransactWriteItems", tokened);
    await client.execute("DeleteItem", { TableName: "Items", Key: { pk: { S: "c" } } });
    const replay = await client.execute("TransactWriteItems", tokened);
    const afterReplay = (await client.execute("Scan", { TableName: "Items" })).Count;

    let mismatch = null;
    try {
      await client.execute("TransactWriteItems", { TransactItems: [put("d")], ClientRequestToken: "once" });
    } catch (e) {
      mismatch = e.type;
    }
    client.terminate();
    return { cancelled, afterCancel, first, replay, afterReplay, mismatch };
  }, ITEMS);

  expect(result.cancelled.type).toMatch(/TransactionCanceledException$/);
  expect(result.cancelled.reasons).toEqual(["None", "ConditionalCheckFailed"]);
  expect(result.afterCancel).toBe(0);
  expect(result.replay).toEqual(result.first);
  // The replay applied nothing, so the item deleted between the calls stays gone.
  expect(result.afterReplay).toBe(0);
  expect(result.mismatch).toMatch(/IdempotentParameterMismatchException$/);
});

test("strictTiming holds a new table in CREATING until it has been described twice", async ({ page }) => {
  const result = await page.evaluate(async (table) => {
    const client = globalThis.dynoxide.makeClient({
      name: `strict-${crypto.randomUUID()}`,
      strictTiming: true,
    });
    await client.ready();
    const created = await client.execute("CreateTable", table);
    let putWhileCreating = null;
    try {
      await client.execute("PutItem", { TableName: "Items", Item: { pk: { S: "a" } } });
    } catch (e) {
      putWhileCreating = e.type;
    }
    const statuses = [];
    for (let i = 0; i < 3; i += 1) {
      statuses.push((await client.execute("DescribeTable", { TableName: "Items" })).Table.TableStatus);
    }
    await client.execute("PutItem", { TableName: "Items", Item: { pk: { S: "a" } } });
    client.terminate();

    const relaxed = globalThis.dynoxide.makeClient({ name: `relaxed-${crypto.randomUUID()}` });
    await relaxed.ready();
    await relaxed.execute("CreateTable", table);
    const relaxedStatus = (await relaxed.execute("DescribeTable", { TableName: "Items" })).Table.TableStatus;
    relaxed.terminate();
    return {
      createdStatus: created.TableDescription.TableStatus,
      putWhileCreating,
      statuses,
      relaxedStatus,
    };
  }, ITEMS);

  // CreateTable answers CREATING with strict timing off too; what differs is
  // what the table does next.
  expect(result.createdStatus).toBe("CREATING");
  expect(result.putWhileCreating).toMatch(/ResourceNotFoundException$/);
  expect(result.statuses).toEqual(["CREATING", "ACTIVE", "ACTIVE"]);
  expect(result.relaxedStatus).toBe("ACTIVE");
});
