# skaidb-java API reference

Every type is a nested class of `com.skaidb.Skaidb`. Signatures are
verbatim from `Skaidb.java`; the README explains how to use them. The JDBC
driver (`com.skaidb.jdbc`) implements the standard `java.sql` interfaces and
is described in [JDBC.md](JDBC.md).

## `Skaidb`

```java
public static final String VERSION;                  // the driver version, e.g. "1.6.0"
public static String version();                      // same, as a method

public static final int CONSISTENCY_ONE    = 0;
public static final int CONSISTENCY_QUORUM = 1;      // default
public static final int CONSISTENCY_ALL    = 2;

public static final String AUTH_SCRAM       = "scram";        // default
public static final String AUTH_CERTIFICATE = "certificate";  // TLS client certificate (EXTERNAL)

public static Connection connect(String dsn);
public static Connection connect(ConnectOptions options);
public static Connection connect(String host, int port, String user, String password);
```

`connect(dsn)` accepts
`skaidb://[user[:password]@]host[:port][,host2[:port]...][/database][?options]`
with options `consistency=one|quorum|all`, `tls=true`, `tls_ca=<pem path>`,
`tls_insecure=true`, `tls_server_name=<name>`, `tls_client_cert=<pem path>`,
`tls_client_key=<pem path>`, `auth_mechanism=scram|certificate`. It dials
immediately and throws `SkaidbException` if no seed connects and
authenticates.

`connect(host, port, user, password)` is the single-host form: QUORUM, no
TLS, no session database.

## `Skaidb.ConnectOptions`

```java
public ConnectOptions();
public ConnectOptions host(String host, int port);      // add a seed
public ConnectOptions host(String hostPort);            // "h" (port 7000) or "h:port"
public ConnectOptions user(String user);                // unset: "anonymous" (SCRAM) or empty (certificate)
public ConnectOptions password(String password);
public ConnectOptions database(String database);
public ConnectOptions consistency(int level);
public ConnectOptions consistency(String level);        // "one" | "quorum" | "all"
public ConnectOptions tls(boolean tls);
public ConnectOptions tlsCa(String pemPath);            // implies TLS
public ConnectOptions tlsInsecure(boolean insecure);    // implies TLS
public ConnectOptions tlsServerName(String name);       // default "skaidb"
public ConnectOptions tlsClientCert(String pemPath);    // implies TLS; needs tlsClientKey
public ConnectOptions tlsClientKey(String pemPath);     // PKCS#8 or PKCS#1 RSA, unencrypted
public ConnectOptions authMechanism(String mechanism);  // AUTH_SCRAM | AUTH_CERTIFICATE
```

Every setter returns `this`. `connect(options)` copies the options, so the
builder can be reused. Certificate login without a client certificate, or
a certificate without its key, throws before dialling. In certificate mode
an unset user is sent as an empty name (the server takes the certificate's
CN); a set one must equal the CN.

## `Skaidb.SkaidbException extends RuntimeException`

```java
public SkaidbException(String message);
public SkaidbException(String message, Throwable cause);
```

The driver's exception type. Unchecked. Transport failures carry the
underlying `IOException` as cause.

### `Skaidb.TransactionConflictException extends SkaidbException`

```java
public TransactionConflictException(String message);
```

Thrown for a server error whose message starts with `transaction conflict:`
(only the prefix is matched; the message is the server's, unchanged): a
`COMMIT` refused because another writer changed a row the transaction
writes after the transaction began. Nothing was committed, the transaction
is over and the connection is back in autocommit and usable, so the whole
transaction can be run again from `BEGIN`. It is a statement error: every
path that throws the server's error text throws this type for that prefix
(`execute`, `query`, `executeRaw`, a `Query`, a batch, a stream), the
connection is not marked broken or re-dialled, and a `Pool` does not count
it against the member.

## `Skaidb.TransactionBody<T>`

```java
@FunctionalInterface
public interface TransactionBody<T> { T run(Connection conn) throws SkaidbException; }
```

The statements of one transaction, for `Connection.transaction` and
`Pool.transaction`: run them on `conn` and return the transaction's result
(`null` for none). Throwing rolls the transaction back. The body runs again
after a conflict, so it must be safe to run more than once and should do
nothing outside the database that a second run would repeat; it does not
send `BEGIN`, `COMMIT` or `ROLLBACK` itself.

## `Skaidb.Session`

```java
public final String database;      // "" when none was chosen (the server's default)
public final String consistency;   // the SET CONSISTENCY statement in force, or null
public final String scanBudget;    // the SET SCAN BUDGET statement in force, or null
public final String searchWait;    // the SET SEARCH WAIT ON statement in force, or null
```

What `Connection.session()` returns and `Connection.restore` takes.

## `Skaidb.Connection implements AutoCloseable`

```java
public Connection setConsistency(int level);          // ONE|QUORUM|ALL for later statements; returns this
public Connection setSearchWait(boolean on);          // SET SEARCH WAIT ON / DEFAULT; returns this
public Query      prepare(String sql);                // '?' placeholders, 1-based setters
public long       execute(String sql);                // affected rows, or -1 for DDL
public ResultSet  query(String sql);                  // a SELECT/CALL with no parameters
public Result     executeRaw(String sql);             // SQL verbatim ('?' is not a placeholder); any answer
public RowStream  stream(String sql);                 // chunked result; owns the connection until done
public RowStream  stream(String sql, Object... params); // the same, '?' bound to params (server >= 0.330)
public <T> T      transaction(TransactionBody<T> body);                            // 3 attempts, "BEGIN"
public <T> T      transaction(TransactionBody<T> body, int attempts);              // "BEGIN"
public <T> T      transaction(TransactionBody<T> body, int attempts, String begin);
public void       subscribe(String stream, String after, EventHandler handler);
public boolean    isUsable();                         // !closed && !broken && !streaming
public String     database();                         // the session database; "" when none was chosen
public Session    session();                          // database, consistency override, scan budget, search wait as noted
public boolean    restore(Session state);             // put the session back to it; false: could not, close the connection
public long       reconnects();                       // re-dials so far (never inside a transaction)
public void       setReadTimeout(int millis);         // bound every read; 0 = none (default)
public int        getReadTimeout();
public void       close();                            // idempotent
```

Semantics:

- Statements are serialised on the connection's monitor.
- `execute` and `query` are shorthands for `prepare(sql).executeUpdate()` /
  `.executeQuery()` with zero parameters (they go through `OP_QUERY`, never
  server-side prepare).
- `stream` throws `connection is busy streaming` if a previous `RowStream`
  is still open, `connection is closed` after `close()`, and
  `server does not support streaming` on a server without the opcode. A
  non-row statement passed to `stream` executes normally and yields a
  stream with no columns whose `getAffected()` is the affected count. A
  `SET CONSISTENCY` statement is sent as an ordinary statement
  (`OP_QUERY`): a server refuses it under the stream opcode.
- `stream(sql, params...)` binds the `?` placeholders in order, typed (any
  value `Query.setObject` takes), and sends them with the SQL in
  `OP_QUERY_STREAM_PARAMS`, server ≥ 0.330; an older server answers
  `server does not support parameterised streaming (skaidb >= 0.330): ...`
  and the connection stays usable. Without parameters (`stream(sql)`, an
  empty or `null` array) the request is `OP_QUERY_STREAM`. The statement
  must be a kind the server prepares (not DDL or a session statement). An
  `Object[]` passed alone is the parameter list; a `List` binds as one
  array value. A value that cannot be bound throws before anything is
  sent. A stream runs at the connection's consistency level.
- `transaction(body, attempts, begin)` sends `begin` verbatim, runs
  `body` with this connection, sends `COMMIT` and returns the body's value.
  `attempts` below 1 (or a null `body` or `begin`) throws before anything
  is sent. A refused `begin` is thrown; the body does not run and nothing
  else is sent. If the body throws, `ROLLBACK` is sent, whatever answers it
  is ignored, and the body's exception is rethrown as it is — never
  retried, even when it is a `TransactionConflictException`. A `COMMIT`
  refused with a `TransactionConflictException` starts over from `begin`,
  with no pause, until the body has run `attempts` times; the last run's
  conflict is thrown. Any other `COMMIT` error is thrown, with no retry and
  no `ROLLBACK`. A transport failure is never retried, and nothing
  re-dials between the answer to `begin` and the end (`begin` itself
  re-dials a broken connection as any statement does): after a failure in
  the body no `ROLLBACK` follows, each later statement of a body that
  swallows the failure throws `the connection was lost during the
  transaction` without being sent, and so does the helper instead of
  sending `COMMIT`. A failure under `COMMIT` is thrown as it is. The
  connection is the calling thread's throughout, so other threads'
  statements wait for the transaction to end — as long as it is at work:
  one that has waited 30 s without the transaction's thread using the
  connection throws `connection is busy in another thread's transaction`
  and is not sent (a body waiting for that very thread would otherwise
  never return). The body ends every `RowStream` it opens: one it leaves open is
  closed by the helper (drained, or the connection is marked broken, as
  `RowStream.close()` does) and the transaction is rolled back — the body's
  exception is thrown, or `connection is busy streaming` when the body
  returned.
- A transaction written by hand is noted: a statement whose first word is
  `BEGIN` opens it once the server accepts it, and `COMMIT [TRANSACTION]`
  or `ROLLBACK [TRANSACTION]` ends it, whatever answers (`--` comments and
  a trailing `;` aside; sent through `execute`, `query`, `executeRaw` or
  `stream(sql)`). While it is open nothing re-dials: after a transport
  failure every statement throws `the connection was lost during the
  transaction` without being sent, until the application ends the
  transaction — `ROLLBACK` returns as the server's would without being
  sent, `COMMIT` throws that error (`... nothing was committed`). The next
  statement then re-dials. A `COMMIT` under which the connection is lost
  throws the transport error with `whether the transaction was committed
  is unknown` appended. `transaction(...)` keeps its own account and is
  not noted.
- A read that exceeds `setReadTimeout` throws and marks the connection
  broken, like any transport error.
- Before a request is written the connection looks at its socket (one
  read that does not wait; under TLS, of the TCP connection beneath the
  session): on an idle connection anything readable — the end of the
  stream, a reset, stray bytes — means the server has closed it. It is
  then marked broken and replaced before anything was sent on it, so the
  statement succeeds on the new connection; inside a transaction it is
  the transaction lost instead. A connection that is streaming is not
  looked at. `Pool.acquire` looks at an idle connection before handing it
  out and drops one the server has closed.
- An interrupt that arrives while a thread waits for the server closes
  the connection and fails the statement with a transport error; the
  interrupt status stays set. An interrupt status set before the call
  changes nothing.
- A transport error marks the connection broken and closes its socket at
  once, so the server drops the session (and a transaction open on it)
  without waiting for the connection's next use; so does a stream that
  loses its place on the wire. The next statement re-dials (seed failover,
  handshake, Hello, `USE`, the session's settings), clears the prepared
  cache, and only then runs.
  The failed statement is not retried.
- The session database is the `database` option until a `USE` statement
  the server accepts enters another (`USE [DATABASE] name [;]`, the name
  bare or double-quoted, `--` comments skipped; any other spelling is not
  noted); `database()` returns it, and an empty string while none was
  chosen (the session is then in the server's `default`). Every re-dial
  enters the current one before the statement that caused it is sent; if
  that `USE` is refused the statement throws its error, the connection
  stays broken and the next statement dials again. A re-dial caused by a
  `USE` statement itself does not enter the old database first (it may
  have been dropped): the `USE` is sent on the new connection and decides;
  refused, it leaves the connection broken, to dial into the database it
  was in. The session's `SET
  CONSISTENCY ...`, `SET SCAN BUDGET ...` and `SET SEARCH WAIT ON` — the
  last of each the server accepted, sent as a statement on any path — are
  noted likewise and sent again after the `USE`, in that order, unless
  `... DEFAULT` (or `SET SEARCH WAIT OFF`) has cleared them; one the server
  refused is not noted, and a setting refused on the new connection fails
  the statement the same way.
- `setSearchWait(true)` sends `SET SEARCH WAIT ON`, `setSearchWait(false)`
  `SET SEARCH WAIT DEFAULT`; the method and the statement are one setting.
  With it on, an `INSERT`, `UPDATE` or `DELETE` outside a transaction
  answers once its rows are searchable (full-text search indexes committed
  on the members holding them, up to the statement timeout), so a search
  that follows sees the write. A wait that fell short throws `cluster
  error: search wait not met: the write is applied, but ...` — the write
  is applied.
- `session()` is the session as noted: `database`, `consistency`,
  `scanBudget` and `searchWait` (the `SET` statements in force, or `null`). `restore(state)`
  puts the connection back to such a state for the next user of a pooled
  connection: `ROLLBACK` if a hand-written transaction is open, `USE` if
  the database differs (`default` for an empty one), then the scan budget,
  the search wait and the consistency override — the state's statement, or
  `SET SCAN BUDGET DEFAULT` / `SET SEARCH WAIT DEFAULT` / `SET CONSISTENCY
  DEFAULT` — each only when it differs. It
  returns `false`, and the connection is to be closed, when the connection
  is gone, closed or streaming or the server refuses a statement.
  `Pool.release` does this with the pool's own session: the pool's
  database, nothing else set.
- `subscribe` blocks until the handler returns `false` or the thread is
  interrupted. It polls `_stream_<name>` in pages of 500 with a 500 ms idle
  sleep.

### `Skaidb.Connection.Event`

```java
public final String id;    // log position; pass as `after` to resume
public final String op;    // change kind
public final Object key;   // row key
public final Object ts;    // change timestamp
public final Object doc;   // row image
```

### `Skaidb.Connection.EventHandler`

```java
public interface EventHandler { boolean handle(Event ev); }   // false = stop
```

## `Skaidb.Query implements AutoCloseable`

```java
public Query setConsistency(int level);   // this statement only; the connection's level is untouched
public Query setInt(int i, int v);        // all setters: 1-based index, return this
public Query setLong(int i, long v);
public Query setDouble(int i, double v);
public Query setBoolean(int i, boolean v);
public Query setString(int i, String v);
public Query setNull(int i);
public Query setObject(int i, Object v);  // any type in the mapping table; null allowed

public ResultSet executeQuery();          // empty ResultSet for a non-row statement
public long      executeUpdate();         // affected rows; -1 DDL; 0 if rows came back
public long      executeBatch(java.util.List<Object[]> rows);   // one round-trip; total affected
public Result    execute();               // rows, affected count or DDL, whichever it was
public int       getParameterCount();     // '?' placeholders outside string literals
public void      close();                 // no-op, for try-with-resources symmetry
```

- The placeholder count is fixed when the `Query` is created; an index
  outside `1..n` throws at `setX` time.
- With ≥ 1 placeholder the statement is prepared server-side and
  parameters travel typed. The connection caches the 240 statements used
  most recently, by text; to prepare another it closes the least recently
  used one on the server (`OP_CLOSE`), so the server's 256 slots for a
  connection never run out. If the server refuses to prepare the statement
  kind (DDL, a session statement), the driver interpolates SQL-quoted text
  instead, where collections/maps/arrays are refused; a refusal that
  starts with `too many prepared statements` is thrown. A `Query` holds no
  statement id of its own: each execution takes the id from the
  connection's cache (preparing the statement if it is not there) and uses
  it under the same hold of the connection, so an id is never executed on
  another socket than the one that issued it — after a re-dial, or with
  threads sharing the connection.
- `executeBatch` requires every row to have exactly the statement's
  parameter count; an empty list returns 0 without a round-trip. A
  statement the server refuses to prepare (DDL, `USE`) runs row by row with
  client-side binding.

## `Skaidb.Result`

```java
public boolean   hasRows();        // the statement returned a result set
public ResultSet getResultSet();   // null when it did not
public long      getAffected();    // a mutation's count; -1 for rows and DDL
public boolean   isDdl();          // neither rows nor a count
```

## `Skaidb.ResultSet`

```java
public boolean  next();                  // advance; false past the last row
public boolean  nextResultSet();         // switch to the next EMITted set of a CALL; false if none
public int      getRowCount();
public String[] getColumnNames();        // a copy

public Object   getObject(int col);      // 1-BASED
public Object   getObject(String name);
public String   getString(int col);      public String  getString(String name);   // null-safe
public int      getInt(int col);         public int     getInt(String name);      // numeric coercion
public long     getLong(int col);        public long    getLong(String name);
public double   getDouble(int col);      public double  getDouble(String name);
public boolean  getBoolean(int col);     public boolean getBoolean(String name);
public boolean  isNull(String name);
```

By-name typed getters throw `column <name> is NULL` on a null cell;
by-index typed getters throw a `NullPointerException`/`ClassCastException`
from the unboxing instead — prefer the by-name form or check `isNull`
first. Unknown names throw `no such column`.

## `Skaidb.RowStream implements AutoCloseable`

```java
public String[] getColumnNames();
public boolean  next();                  // pulls the next chunk when needed; false at RowsEnd
public Object   getObject(int i);        // 0-BASED
public Object   getObject(String name);
public long     getAffected();           // a non-row statement's affected count; -1 otherwise
public boolean  nextResultSet();         // switch to the next EMITted set of a CALL; false if none
public boolean  isStreamed();            // false when the server answered in one frame (no rows, a CALL's sets)
public void     close();                 // drains the rest (≤ 8 MB) or marks the connection broken; idempotent
```

Not thread-safe. Reading to the end releases the connection before
`close()`; a server error mid-stream throws from `next()` after releasing.
A `CALL` whose body `EMIT`s result sets is answered with all of them in one
frame even when streamed: the stream starts on the first set,
`nextResultSet()` walks the rest, and it never holds the connection.

## `Skaidb.Pool implements AutoCloseable`

```java
public interface Work<T> { T run(Connection conn); }

public Pool(String dsn);                                  // up to 10 idle, default balancing
public Pool(String dsn, int maxsize);                     // maxsize >= 1 bounds the IDLE set
public Pool(String dsn, PoolOptions options);
public Pool(ConnectOptions connect);
public Pool(ConnectOptions connect, PoolOptions options);

public Connection acquire();                              // under the pool-wide affinity key
public Connection acquire(Object affinity);               // idle (and not closed by the server) to the picked member, else a fresh dial
public void       release(Connection c);                  // puts its session back and parks it; closes it if it cannot, or no room remains
public <T> T      withConnection(Work<T> work);
public <T> T      withConnection(Object affinity, Work<T> work);
public <T> T      transaction(TransactionBody<T> body);                            // 3 attempts, "BEGIN"
public <T> T      transaction(TransactionBody<T> body, int attempts);              // "BEGIN"
public <T> T      transaction(TransactionBody<T> body, int attempts, String begin);
public List<Member> members();                            // snapshot per member, ordered by endpoint
public void       close();                                // closes every idle connection, stops the background thread
```

Thread-safe. A malformed DSN throws from the constructor. The probe and
discovery refresh run on one daemon thread per pool, started on first need.
Every borrower gets a connection in the pool's session — its database
(`default` without one), no transaction open, no consistency override, no
scan budget, no search wait: `release` puts back what the borrower changed
(`Connection.restore`), sending only what is needed, and closes a
connection it cannot put back.
`transaction` is `Connection.transaction` on one connection checked out
(under the pool-wide affinity key) for the whole transaction and returned
after; its arguments are checked before the checkout.
Balancing follows
[PROTOCOL.md §6.1](https://skaidb.org/docs/PROTOCOL.html#61-balancing-a-pool-across-members);
the README's [Balancing across members](../README.md#balancing-across-members)
explains each option.

### `Skaidb.Pool.Member`

```java
public final String  endpoint;   // what the pool dials, host:port
public final String  canonical;  // the member's own SHOW ENDPOINTS name; null until discovered
public final String  state;      // ready | ejected | resyncing | unreachable | unlisted
public final Double  latencyMs;  // round-trip average; null until measured
public final int     inUse;      // checked out now
public final int     idle;       // idle in the pool
public final boolean seed;       // a configured endpoint (never dropped by discovery)
```

### `Skaidb.PoolOptions`

A mutable builder; every setter returns `this` and refuses an invalid value
with `SkaidbException`.

```java
public PoolOptions maxSize(int maxSize);                   // 10; >= 1
public PoolOptions loadBalancing(LoadBalancing policy);    // RANDOM
public PoolOptions loadBalancing(String policy);           // "random" | "round_robin" | "least_latency"
public PoolOptions idleOrder(IdleOrder order);             // LIFO
public PoolOptions idleOrder(String order);                // "lifo" | "fifo"
public PoolOptions discover(boolean discover);             // false
public PoolOptions refreshInterval(Duration interval);     // 60 s (5 s while a member is not ready)
public PoolOptions readYourWrites(Duration window);        // zero = off
public PoolOptions ejectErrors(int n);                     // 3; >= 1
public PoolOptions ejectLatencyFactor(double factor);      // 3.0; 0 disables
public PoolOptions ejectLatencyFloor(Duration floor);      // 50 ms
public PoolOptions ejectBackoff(Duration backoff);         // 5 s, doubling per repeat
public PoolOptions ejectBackoffMax(Duration max);          // 60 s
```

### `Skaidb.LoadBalancing`, `Skaidb.IdleOrder`

```java
public enum LoadBalancing { RANDOM, ROUND_ROBIN, LEAST_LATENCY;
    public static LoadBalancing parse(String name); }      // case-insensitive
public enum IdleOrder { LIFO, FIFO;
    public static IdleOrder parse(String name); }
```

## Wire protocol

The driver implements the skaidb binary protocol on port 7000: framing,
SCRAM-SHA-256 handshake (with mutual verification when a password is set),
the EXTERNAL (TLS client certificate) handshake,
`OP_QUERY` (1), prepare/execute (2–4), streaming (5–7), batch (7), Hello
(8), streaming with parameters (9) and the `ResultSets` reply (8). The
specification is published at <https://skaidb.org/docs/PROTOCOL.html>.
