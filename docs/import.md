# Import CLI

Import data from DynamoDB Export (JSON Lines format) into a Dynoxide database, with optional anonymisation.

Import runs in one of two mutually exclusive modes. **File mode** (`--output`)
writes a SQLite file, vacuums it, and optionally compresses it. **Serve mode**
(`--serve` or `--mcp`) imports into an in-memory database and starts a server
on top of it, leaving nothing on disk.

## Basic import

```sh
dynoxide import \
  --source ./export-data/ \
  --schema schema.json \
  --output snapshot.db
```

The `--source` directory should follow DynamoDB Export structure. Each part is JSON Lines, named `.json` or `.jsonl`, plain or gzipped:

```
export-data/
├── Users/
│   └── data/
│       └── 00000000.json.gz
└── Orders/
    └── data/
        └── 00000000.json.gz
```

The `--schema` file contains DescribeTable JSON (the output of `aws dynamodb describe-table`):

```sh
aws dynamodb describe-table --table-name Users > schema.json
```

A table in it with no `BillingModeSummary`, `BillingMode` or
`ProvisionedThroughput`, as a hand-written schema often has, is made on
demand. A GSI throughput of 0 and 0 counts as none and is dropped. If one
of its GSIs has units of its own, the table is refused for its missing
throughput, naming it. The same holds for `dynoxide --schema`, which skips
a table already in the `--db-path` file without checking its schema.

## Table filtering

```sh
dynoxide import --source ./export/ --schema schema.json --output snapshot.db \
  --tables Users,Orders
```

A name the export does not hold fails the run before anything is written,
and the error says which tables it does hold.

## Anonymisation

Create a rules file (`rules.toml`):

```toml
[[rules]]
match = "attribute_exists(email)"
path = "email"
action = { type = "fake", generator = "safe_email" }

[[rules]]
match = "begins_with(pk, :prefix)"
values = { ":prefix" = "USER#" }
path = "fullName"
action = { type = "fake", generator = "name" }

[[rules]]
match = "attribute_exists(phone)"
path = "phone"
action = { type = "mask", keep_last = 4, mask_char = "*" }

[[rules]]
match = "attribute_exists(ssn)"
path = "ssn"
action = { type = "hash", salt_env = "ANON_SALT" }

[[rules]]
match = "attribute_exists(notes)"
path = "notes"
action = { type = "redact" }

[consistency]
fields = ["userId", "email"]
```

```sh
ANON_SALT="$(openssl rand -base64 24)" dynoxide import \
  --source ./export/ \
  --schema schema.json \
  --rules rules.toml \
  --output anonymised.db
```

**Action types:**

| Action | Description |
|--------|-------------|
| `fake` | Replace with generated data (`safe_email`, `name`, `phone_number`, `address`, `company_name`, `sentence`, `word`, `first_name`, `last_name`). Takes an optional `seed_env`, below |
| `mask` | Keep last N characters, mask the rest (`keep_last`, `mask_char`) |
| `hash` | HMAC-SHA256 keyed on a salt from an env var (`salt_env`, required, 16 bytes or more), over a canonical encoding of the value, so a map, list or set hashes as stably as a string |
| `redact` | Replace with `[REDACTED]` |
| `null` | Replace with NULL |

**Match expressions** use DynamoDB ConditionExpression syntax, so anything a
ConditionExpression can say works: `attribute_exists`, `attribute_not_exists`,
`attribute_type`, `begins_with`, `contains`, `size`, comparisons, `BETWEEN`,
`IN`, and `AND` / `OR` / `NOT`. As on DynamoDB, an operand that is not a path
is a `:name` reference rather than an inline literal, and the rule's `values`
table supplies it in the shape of ExpressionAttributeValues. Strings become
`S`, integers and floats `N`, booleans `BOOL`.

An attribute whose name is a DynamoDB reserved word (`name`, `status`, `type`
and the rest) goes through a `names` table as `#alias`, exactly as
ExpressionAttributeNames would:

```toml
[[rules]]
match = "begins_with(pk, :prefix) AND attribute_exists(#n)"
values = { ":prefix" = "USER#" }
names = { "#n" = "name" }
path = "name"
action = { type = "fake", generator = "name" }
```

The rules file is validated before any data is read. A reference with nothing
behind it, a name or value nothing references, and an operand of the wrong
type for its function all fail there, with the same messages DynamoDB gives
for the equivalent request.

**Consistency:** Fields listed in `[consistency].fields` produce the same anonymised value across all tables in a single import run. Same input + same salt = same output. Consistency is per field: `email` and `contactEmail` holding the same address get different fake values unless both are derived from one attribute, which is what `--data-model` does for keys.

### Single-table designs

Rules rewrite whole attribute values. In a single-table design the sensitive
value is usually also inside a key, `pk = "CUSTOMER#a.okonkwo@example.co.uk"`,
and a rule on `email` never touches it. Without a data model the import
reports this once in its warnings, because the output would otherwise look
anonymised while every partition key still holds the real address.

Pass the same [OneTable](https://doc.onetable.io/) schema the MCP server uses
as `--data-model` and the importer rebuilds keys from the anonymised
attributes:

```sh
dynoxide import \
  --source ./export/ \
  --schema schema.json \
  --rules rules.toml \
  --data-model onetable.json \
  --output anonymised.db
```

For each item the importer:

1. resolves the entity, by the type attribute (`_type` by default) or, failing
   that, by which entity's key templates reproduce the item's keys
2. notes which of `pk`, `sk` and the GSI keys the entity builds from a template
   such as `user#${email}`
3. applies the rules to the attributes
4. renders those keys again.

The prefix survives, and the key and the attribute agree by construction, so a
rule on `email` is all a `User` entity needs.

The schema's `indexes.primary` says which model attributes hold the primary
key, and the DynamoDB attribute names come from the `--schema` file. GSI keys
are matched by index name, so the OneTable index `name` must match the
DynamoDB index.

Only a key that is actually rebuilt takes part in the join check (see
[What the check cannot see](#what-the-check-cannot-see)). One left holding
its original value has already been reported as a template that does not
reproduce, which is the accurate diagnostic for it.

A model describes one table. When rules are given and the export holds more
than one table, pass `--tables` naming the one the model describes. Without
it the import refuses to start, since every row of the other tables would
match no entity. With no rules the model rebuilds nothing and is never matched
against a row, so a run that passes it only for serving can cover every table.

Templates follow OneTable's own forms: `${name}`, a dotted path that reaches
into a map (`${address.city}`), and `${name:length:pad}` sort padding, which
prefixes the value with `pad` (default `0`, as OneTable treats an empty one)
until it is `length` characters.

Two template shapes fail the import rather than leaving a key silently
unrebuilt: an unclosed `${`, and a key built from another templated key, which
could only be rendered correctly in dependency order.

An item carrying the type attribute is matched by it. One that does not is
matched on the shape of its keys, constant templates included, since a
constant `sk` is often the only thing separating two entities that share a
partition template.

An index counts when the entity templates either of its keys. So a GSI that
hashes on a plain attribute such as a tenant id and sorts on `user#${email}`
still gets its sort key rebuilt.

The OneTable index's `name` has to match the DynamoDB index. Otherwise
OneTable defaults it to the schema key (`gs1`) and the importer can't tell
which index is meant. The importer reports any index in the model that the
table doesn't have. It also counts the items that carry a key of an index the
model never names, since that index is the one the model meant and its keys
were not rebuilt.

**Local secondary indexes are not rebuilt.** OneTable declares one with a sort
key and no hash key, so it never reaches the model as an index the importer
can act on, and an LSI sort key keeps the value it arrives with. The import
says so when the table has any.

A key is only rewritten when its template reproduces the value the item
arrived with. A key the template cannot reproduce, or that names an attribute
the item does not carry, is left as it is and reported once per entity and
key. Watch for that last case. Say an `Order` item's `pk` holds the
customer's email, but no attribute on the item holds that email: the key
can't be rebuilt, because there is nothing to derive it from. Give the entity an
attribute for the value and put it in the template.

**Name that attribute the same on every entity that shares the value, and
list the name in `[consistency] fields`.** You need both, because consistency
is keyed on the attribute name. An `Order` carrying `customerEmail` where the
`Customer` carries `email` is two namespaces. The same real address
anonymises to two different values, both keys rebuild correctly, and the order
lands in a different partition from its customer.
The same name in both places with no `[consistency]` entry fails the same
way, since each item is then anonymised independently. Name it `email` on
both and list `email`, and the order stays in its customer's partition.

The importer enforces the second half. When two entities build the same key
from the same template, an anonymised attribute that template reads has to be
consistency-tracked, or their keys can't agree. It's a warning when the model
says this could happen, and an error once the anonymisation is seen to take
one original key to two different values. Usually that's two entities
disagreeing, but one entity can do it on its own: many rows sharing a
partition, each drawing its own fake, leave that partition split the same way.

```
entity 'Customer' and entity 'Order' took the same original pk to different
values, so their keys no longer agree and they will not join. Give both
entities the same attribute name for that value. Add 'email' to
[consistency] fields, or use a deterministic action such as hash
```

One entity splitting a partition of its own fails the same way:

```
entity 'Order' took one original pk to more than one value, so rows that
shared a partition no longer share one and a query for them comes back with
part of what it held. Add 'email' to [consistency] fields, or use a
deterministic action such as hash
```

Splitting a **sort** key is reported rather than fatal, because rows share a
sort value for reasons that are not relationships. Two people of one name under
one tenant share `NAME#...` and were never related, so failing the import there
would block a legitimate export:

```
entity 'Order' took one original gs1sk to more than one value. Those rows stay
in their partitions, so nothing is lost from a query on the partition, but a
query matching that gs1sk exactly used to return them together and will not now
```

The check groups on the key attribute rather than the template text, so it
covers the ordinary single-table join. A `Customer` keyed `CUSTOMER#${email}`
and an `Order` keyed `CUSTOMER#${customerEmail}` build the same partition from
differently named attributes, and requiring identical template text would miss
it.

It compares the whole key value rather than one attribute the template reads,
so two composite keys that merely share a component are left alone.
`TENANT#a#${email}` and `TENANT#b#${email}` never agreed and have no join to
lose.

It fails on what the anonymisation actually produced, rather than on the model
or on a shared input. So importing one entity's slice still works, and so does
a deterministic action such as `hash`, which takes both entities to the same
result and keeps them joined without any `[consistency]` entry at all.

Every outcome for a key is kept, not just the first, so a break is found
whatever order the export happens to be in.

The field it names is always a top-level one, because that is what
`[consistency] fields` is keyed on. A template reading `${contact.email}`
is reported as `contact`.

### Limits

- **One export file** may yield at most 50 GB, inflated or not. Past that the
  import fails rather than stopping at the limit, since a file that stops
  quietly reads as a short export that imported cleanly.
- **A single line** may be at most 4 MB, about ten times the largest DynamoDB
  item. A longer one is skipped and reported, and it is never held in memory
  past the limit.
- **An item** nests at most 32 levels, as in DynamoDB.
- **An item** is at most 400 KB (409,600 bytes), counting its entries in the
  table's local secondary indexes, and a secondary index key value is held to
  the size of a table key, as a PutItem is. An item over either limit fails
  the import with PutItem's message, or, under `--continue-on-error`, is left
  out as any other refused item is (see Options).

### Scoping a rule to tables

A rule applies to every table unless it names some:

```toml
[[rules]]
match = "attribute_exists(total)"
path = "total"
action = { type = "redact" }
tables = ["Orders"]
```

The scope matters most with `--tables`. A rule for a table the run leaves out
has nothing to do, so it's reported as not applied. An unscoped rule that
fires on no item is reported differently, as having anonymised nothing.

A table name the schema file does not have is an error, and the run stops
before it reads any data. A rule scoped to `Usres` would otherwise apply to
nothing and pass for one whose table was left out on purpose.

### Exit codes

An import that leaves an original value in the output exits **3** rather than
0. That covers what the run actually saw:

- a rule that anonymised nothing
- a key whose template could not rebuild it
- a key the model never templated that still holds a value a rule replaced
- items matching no entity
- keys of an index the model never names, on a table whose model names an
  index it lacks
- values a `mask` kept whole.

Each one is printed again at the end under the count, so the reason is in
front of you. `--serve` and `--mcp` are gated the same way, before any server
starts.

`--accept-exposure` returns those runs to 0 for the cases you have looked at
and accept. Everything else is unchanged: 0 is a clean import, 1 is a failure,
and 3 is a run that finished while leaving something behind.

From 1.8.0, `--serve` with a fixed `--port` that's already taken exits 4, the
same as `serve`, so a launcher can tell a taken port from a failed import. It
binds the port before it imports, so a taken port is found before any of
the import runs. With `--mcp`, an MCP port that can't be bound stops the run
there too, with exit 1.

A request sent while the import runs is held until the server starts
serving, or dropped if the run stops first (an import that fails, or one
the exposure gate stops with exit 3). A check that only sees whether the
port is open therefore passes early. `import --serve` has no ready line, so
wait for an HTTP answer instead, such as a `ListTables` call that succeeds.
[Knowing it's ready](launcher.md#knowing-its-ready) covers reporting a taken
port.

A warning on its own does not change the exit code. Every message the import
raises carries a concern, decided where it is raised:

- an *exposure* is a value the run saw reach the output
- a *caution* is something it could not do or could not check.

Only exposures change the exit code, which is why they are printed
separately. If you're using the crate, `ImportSummary::notices` carries each
message with its concern.

### What the check cannot see

The check compares the key values two rows arrived with, so it only finds a
break where rows shared a key value and stopped sharing one. That leaves
shapes it can't see, and they fail quietly, like everything else here. Read
this before treating a clean run as proof the relationships survived.

- **A key built by embedding rather than repeating.** An adjacency-list or
  hierarchical design where a child's sort key carries its parent's id as a
  prefix, `ORDER#${customerId}#${orderId}`, never produces two rows holding
  the same key value, so no two rows are ever compared. The relationship is
  real and the check cannot see it. Put the embedded attribute in
  `[consistency] fields`, or use `hash` for it, and do not rely on the check
  to tell you.
- **A relationship the data model does not describe.** Only attributes an
  entity's templates name are tracked. A join your application makes by
  reading one attribute and querying another is invisible here.
- **Anything past the cap.** The check holds a million distinct keys for
  each shared key it tracks. Past that it keeps checking the keys it already has and reports how
  many it could not take on, so the run tells you the check was partial, but
  a break among the ones it skipped is not found.
- **A key whose value is not a string, a number or binary.** Those are not
  compared, and the collision counter is what notices if they pile up.

A warning is not a failure. Only a break the check actually observes stops
the import with an error. An exposure, one of the cases under
[Exit codes](#exit-codes), lets the import finish and then exits 3. Everything
else on this page is reported and the run exits 0. Read the warnings.

In file mode nothing is written on the error path, so a failed import leaves
no database rather than a broken one. The library entry point `run_into`
writes into a database you supply, so there a failure on a later table leaves
the earlier ones in place.

Entities that merely reuse a key name cost nothing, because what is compared
is the whole key value an item arrived with. `account#${id}` and
`project#${id}` are different entities' own ids, and `account#a1` never
equalled `project#p1`. Two entities whose sources no rule rewrites are left
alone too, since their keys still agree. One rewritten entity beside one that
keeps its value is the ordinary break (an `Order` still keyed on the real
address after its `Customer` has moved), and that is reported the same way.

**Prefer `hash`, or a seeded `safe_email`, for an attribute a key is built
from.** The other actions each go wrong in their own way, and the importer
warns about the three that collapse before it reads any data:

| Action | What it does to a key built from it |
|---|---|
| `hash` | Same input gives the same output, so keys agree and rows stay distinct. The safe choice. |
| `fake` | Depends on the generator. `safe_email` carries a derived suffix, so repeats are unlikely at ordinary sizes (a probabilistic bound, covered under [Generated values and collisions](#generated-values-and-collisions)). `word`, `first_name` and the rest draw from small pools, so a few hundred people already produce repeats, and each repeat merges two identities onto one key. Without a `seed_env` every entity also draws independently, so a value two entities share has to be in `[consistency] fields` or they stop joining. |
| `mask` | Two values that share their last few characters mask to the same text, so they collide too. |
| `redact` | Every item renders the same key and overwrites the last. |
| `null` | The key cannot render at all, so every item keeps the value it arrived with. The most thorough-sounding action leaves the most personal data in the keys. |

Collisions are counted whichever way they arise, and the overwritten item's
index entries go with it, so the output stays internally consistent even when
rows are lost.

**The salt is what keeps `hash` safe.** `hash` requires one because an
unkeyed digest of a low-entropy value is trivially reversible. An attacker
with the hashed output hashes a wordlist of plausible email addresses and
matches them off, recovering the originals without ever touching your data.
The salt makes that wordlist useless, so it needs to be an actual secret.
`ANON_SALT=test` gives you the reversibility back.

The importer enforces both. It rejects an empty variable, because that's what
an unset CI secret looks like and it would otherwise pass through as if it
were a value. It also rejects anything shorter than 16 bytes, which fails in
exactly the same way but looks deliberate, so nothing would ever prompt you to
look at it.
The same floor applies to a `fake` rule's `seed_env`, which is a secret on the
same terms. Generate one with `openssl rand -base64 24`.

The salt is used as an HMAC-SHA256 key rather than a prefix, so it never shares
a byte string with the value it protects. The value is tagged with its
DynamoDB type and length-prefixed, which means the string `"123"` and the
number `123` pseudonymise to different values rather than silently merging.

Keep the salt somewhere the anonymised output does not go. Anyone holding both
can re-derive every original value.

`hash` is pseudonymisation rather than anonymisation. Equal inputs give equal
outputs by design, which is what keeps joins working, but it also means the
shape of the original data survives into the keys and anyone holding the salt
can re-derive every one of them. Treat a hashed export as sensitive, not
anonymous.

Rebuilt keys can collide, so `--data-model` imports on the index-maintaining
write path rather than the faster one that assumes every key is unique, and so does a rules file
that names a key attribute directly. An import whose rules leave every key
alone takes its keys from the export unchanged, cannot collide, and keeps the
faster path.

**A rule that names a key attribute directly wins on the items it rewrote.**
That key is not rebuilt from its template and the rule's value is stored
instead. This is decided per item from what the rules actually did, not from
which rules looked like they would match, because each rule's condition sees
the item as the rules before it left it. Deciding otherwise would leave a key
unrebuilt, with its real value intact, on items the rule never touched.

When `--mcp` is set, `--data-model` also serves as the MCP data model unless
`--mcp-data-model` is given.

### Making `fake` repeatable

By default `fake` draws a new value every time it runs, so importing the same
export twice gives two different sets of names and addresses. That is fine for
a throwaway database and awkward for one committed as a test fixture, where
every refresh rewrites values that did not change and buries any real
difference in churn.

Give the rule a `seed_env` and the generated value becomes a function of the
original:

```toml
[[rules]]
match = "attribute_exists(email)"
path = "email"
action = { type = "fake", generator = "safe_email", seed_env = "ANON_SEED" }
```

```sh
ANON_SEED="$(openssl rand -base64 24)" dynoxide import ...
```

The same input and the same seed give the same output on every run, so a
fixture only changes where the source data did. A different seed gives an
entirely different mapping.

The promise is scoped to a fixed build. The value is produced by a generator
drawing from a seeded random stream, and neither the stream nor the generator's
word lists promise to stay identical across upgrades of those dependencies. So
the same dynoxide gives the same answer every time, and a future dynoxide may
not. Refresh a fixture in one go rather than expecting values to survive an
upgrade untouched.

Only scalar values are derived. A seeded `fake` draws fresh for a map, list or
set rather than claim a repeatability it cannot deliver, so those still go
through `[consistency] fields` if two items holding the same one have to agree.
`hash` does derive from them, over a canonical encoding that sorts a map's
entries by key and a set's members before reading them.

**The seed is a secret, for the same reason the hash salt is.** Anyone holding
both the original data and the seed can re-run the import and reproduce the
mapping from real value to fake one, which undoes the anonymisation. Use a
randomly generated value, not a memorable one: a short or guessable seed can be
searched offline against a handful of known pairs. An empty variable is
rejected rather than accepted quietly, since that is the shape an unset CI
secret takes.

Omitting `seed_env` is not the same risk. Without a seed there is no mapping to
reproduce, because each run draws fresh. The exposure comes from a seed that
someone else can obtain or guess.

A seeded rule does not need its field in `[consistency]`. The derivation
already guarantees one input maps to one output everywhere.

Do not mix rule shapes on one consistency field. A seeded rule derives its
value and never touches the consistency map, so pairing it with an unseeded
rule, a different seed or a different generator on the same field means one
input can leave with two different values depending on which rule matched. The
import reports it, because nothing in the output would.

### Generated values and collisions

On its own the `safe_email` generator has roughly nine thousand possible
addresses, a first name against three `example.` domains. That is small enough
that a few hundred items produce repeats, and a repeat is not cosmetic: if the
attribute is one a key is built from, two people collapse onto the same key and
one row overwrites the other.

Generated addresses therefore carry a derived suffix in the local part, so
`alice@example.com` becomes something of the form
`juvenal.3f2a91b8c4d5e6f7@example.com`. It is still an address, and the space
is around 1.7e23.

That is a probabilistic bound rather than a guarantee. Duplicates become
likely far sooner than the size of the space suggests, so the number matters:
a shorter suffix would still give roughly a one in a hundred chance of some
duplicate across a million distinct inputs, which is an ordinary export. The
import counts collisions either way, because a merged identity is silent.

The other generators keep their pools. `word`, `first_name` and the rest are
small, so prefer `hash` or a seeded `safe_email` for anything a key is built
from.

## Options

```sh
# Overwrite an existing output file
dynoxide import --source ./export/ --schema schema.json --output snapshot.db --force

# Leave out an item the import refuses instead of aborting, and import the rest
dynoxide import --source ./export/ --schema schema.json --output snapshot.db --continue-on-error

# Compress output with zstd
dynoxide import --source ./export/ --schema schema.json --output snapshot.db --compress
# Produces snapshot.db.zst
```

Without `--continue-on-error`, an item the import refuses fails the
whole import, and the error names the table and the item's key:

```text
error: Batch import error for 'Users': Item size has exceeded the maximum allowed size (the item with key {"pk":{"S":"USER#15"},"sk":{"S":"PROFILE"}})
```

With it, the import leaves out each item it refuses, writes the rest of that
item's batch, and exits 0. That covers every reason an item is refused: an
item over 400 KB, a missing or wrongly typed key, an index key of the wrong
type or over its size limit, and an attribute value a write would refuse,
such as an empty set. The summary counts the items left out, and a
warning names each one by its table and key:

```text
Import complete:
  Tables: 1
  Items:  30
  Refused: 1 (left out under --continue-on-error; each is named below)
  Output: snapshot.db
Warnings:
  - table 'Users': skipped the item with key {"pk":{"S":"USER#15"},"sk":{"S":"PROFILE"}}, which the import refused: Item size has exceeded the maximum allowed size
```

The key is printed as the import wrote it, so a rule that rewrites a key
attribute shows the rewritten value. An item with no usable key is named as
"an item with no key". A failure that isn't one item's, such as the database
itself refusing a write, still leaves out that whole batch and is reported as
a warning. Each table's batches are written in transactions either way, so a
batch is written whole or, under the flag, whole less the items it refused.

## Serve mode

Import straight into memory and serve it, with no file written. Useful for a
throwaway environment seeded from a production export, where you want the data
to disappear when the process does.

```sh
# HTTP server on the imported data
dynoxide import --source ./export/ --schema schema.json --serve --port 8000

# stdio MCP server on the imported data
dynoxide import --source ./export/ --schema schema.json --mcp

# Both: HTTP on --port, MCP over HTTP on --mcp-port
dynoxide import --source ./export/ --schema schema.json --serve --mcp --mcp-port 8100
```

`--serve` and `--mcp` both conflict with `--output`. Used alone, `--mcp` starts
a stdio MCP server; combined with `--serve` it starts an HTTP MCP server
instead.

| Flag | Default | Description |
|------|---------|-------------|
| `--serve` | off | Start an HTTP server on the imported data |
| `--host` | `127.0.0.1` | Bind address (requires `--serve`) |
| `--port` | `8000` | HTTP port (requires `--serve`) |
| `--mcp` | off | Start an MCP server on the imported data |
| `--mcp-port` | `8100` | MCP HTTP port, used with `--serve --mcp`. It can't be the same as `--port`, so `--port 8100` needs another `--mcp-port`. |
| `--mcp-read-only` | off | Reject write operations over MCP (requires `--mcp`) |
| `--log quiet` | off | Suppress the started servers' informational lines (conflicts with `--output`) |
| `--strict-timing` | off | Tables and indexes made through the started servers pass through DynamoDB's transient states (also `DYNOXIDE_STRICT_TIMING`). The imported tables are ready at once either way. See [strict timing](compatibility-summary.md#strict-timing) |
| `--s3-root <DIR>` | none | Folder that stands in for S3 for StartBulkPutItems on the started servers (also `DYNOXIDE_S3_ROOT`). See [bulk put](bulk-put.md) |

`--log quiet` only quiets the servers. The import's own progress lines, its
summary and its warnings always print, because they are the record of what was
imported and anonymised, and the exposure check still stops the run with exit
3.

Anonymisation applies the same way in serve mode: pass `--rules` and the data
is masked before it reaches the in-memory database.

