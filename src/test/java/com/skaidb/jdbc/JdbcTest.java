package com.skaidb.jdbc;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.skaidb.ConformanceServer;
import com.skaidb.Skaidb;
import java.math.BigDecimal;
import java.net.ServerSocket;
import java.sql.BatchUpdateException;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLDataException;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLIntegrityConstraintViolationException;
import java.sql.SQLInvalidAuthorizationSpecException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLRecoverableException;
import java.sql.SQLSyntaxErrorException;
import java.sql.SQLTransactionRollbackException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.ServiceLoader;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * The JDBC layer through {@link DriverManager}, against the conformance
 * harness's fake server: the vectors' reference exchanges where they fit,
 * scripted ones (built from the wire spec) for the rest.
 */
class JdbcTest {

    static final int QUORUM = Skaidb.CONSISTENCY_QUORUM;

    static Properties creds() {
        Properties p = new Properties();
        p.setProperty("user", ConformanceServer.username());
        p.setProperty("password", ConformanceServer.password());
        return p;
    }

    static String url(ConformanceServer s, String rest) {
        return "jdbc:skaidb://127.0.0.1:" + s.port() + rest;
    }

    static ConformanceServer vectorCase(String name) throws Exception {
        return new ConformanceServer("ok", ConformanceServer.exchangesOf(ConformanceServer.caseNamed(name)));
    }

    static ConformanceServer.Exchange ex(byte[] request, byte[]... responses) {
        return new ConformanceServer.Exchange(request, List.of(responses));
    }

    static ConformanceServer.Exchange query(String sql, byte[]... responses) {
        return ex(ConformanceServer.queryRequest(sql, QUORUM), responses);
    }

    static void finish(ConformanceServer s) throws Exception {
        assertNull(s.finish());
    }

    // ---- registration and URLs --------------------------------------------------------

    @Test
    void discoveredThroughServiceLoaderAndDriverManager() throws SQLException {
        boolean found = false;
        for (Driver d : ServiceLoader.load(Driver.class)) found |= d instanceof SkaidbDriver;
        assertTrue(found, "META-INF/services/java.sql.Driver lists SkaidbDriver");
        assertInstanceOf(SkaidbDriver.class, DriverManager.getDriver("jdbc:skaidb://localhost"));
        SkaidbDriver d = new SkaidbDriver();
        assertTrue(d.acceptsURL("jdbc:skaidb://h:7000/db"));
        assertFalse(d.acceptsURL("jdbc:postgresql://h/db"));
        assertNull(d.connect("jdbc:postgresql://h/db", new Properties()), "a foreign URL is not ours");
        assertEquals(Skaidb.VERSION.split("\\.")[0], Integer.toString(d.getMajorVersion()));
        assertFalse(d.jdbcCompliant());
        assertTrue(d.getPropertyInfo("jdbc:skaidb://h", new Properties()).length >= 10);
    }

    @Test
    void urlParsing() throws SQLException {
        JdbcUrl u = JdbcUrl.parse(
            "jdbc:skaidb://h1:7001,h2,[::1]:7003/my%20db?user=ada&password=p%40ss+w%26rd&consistency=all&tls=true"
                + "&transaction=atomic&read_timeout=1500&fetch_size=100", null);
        assertEquals("my db", u.database);
        assertEquals("ada", u.values.get("user"));
        assertEquals("p@ss+w&rd", u.values.get("password"), "percent-decoded, '+' kept");
        assertEquals("all", u.values.get("consistency"));
        assertTrue(u.atomicTransactions);
        assertEquals(1500, u.readTimeoutMs);
        assertEquals(100, u.fetchSize);

        Properties over = new Properties();
        over.setProperty("password", "from-props");
        over.setProperty("hikari.whatever", "ignored");
        over.setProperty("CONSISTENCY", "one");
        JdbcUrl o = JdbcUrl.parse("jdbc:skaidb://h/?password=from-url&consistency=all", over);
        assertEquals("from-props", o.values.get("password"), "Properties override the URL");
        assertEquals("one", o.values.get("consistency"));
        assertEquals("", o.database);
        assertFalse(o.atomicTransactions);

        for (String bad : new String[] {
                "jdbc:skaidb:h", "jdbc:skaidb://", "jdbc:skaidb://h/?nope=1", "jdbc:skaidb://u:p@h/",
                "jdbc:skaidb://h/?consistency=eventual", "jdbc:skaidb://h/?transaction=serial",
                "jdbc:skaidb://h/?read_timeout=-1", "jdbc:skaidb://h/?tls=maybe", "jdbc:skaidb://h/?x=%zz",
                "jdbc:skaidb://h/?auth_mechanism=kerberos" }) {
            SQLException e = assertThrows(SQLException.class, () -> JdbcUrl.parse(bad, null), bad);
            assertEquals("08001", e.getSQLState(), bad);
        }
        // Checked when dialling, before any socket is opened.
        SQLException cert = assertThrows(SQLException.class,
            () -> DriverManager.getConnection("jdbc:skaidb://127.0.0.1:1/?auth_mechanism=certificate"));
        assertEquals("08001", cert.getSQLState());
        assertTrue(cert.getMessage().contains("client certificate"), cert.getMessage());
    }

    @Test
    void seedFailoverAndConsistencyFromTheUrl() throws Exception {
        int dead;
        try (ServerSocket s = new ServerSocket(0)) { dead = s.getLocalPort(); }
        ConformanceServer server = vectorCase("query_consistency_one");
        try (Connection c = DriverManager.getConnection(
                "jdbc:skaidb://127.0.0.1:" + dead + ",127.0.0.1:" + server.port() + "/?consistency=one", creds());
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT 1")) {
            assertTrue(rs.next());
            assertEquals(1, rs.getInt("x"));
            assertEquals(1, rs.getInt("X"), "labels match case-insensitively");
            assertFalse(rs.next());
        }
        finish(server);
    }

    // ---- statements -------------------------------------------------------------------

    @Test
    void queryThroughDriverManager() throws Exception {
        ConformanceServer server = vectorCase("query_rows_several");
        try (Connection c = DriverManager.getConnection(url(server, ""), creds());
             Statement st = c.createStatement()) {
            assertTrue(st.execute("SELECT id, name FROM t"));
            assertEquals(-1, st.getUpdateCount());
            ResultSet rs = st.getResultSet();
            ResultSetMetaData md = rs.getMetaData();
            assertEquals(2, md.getColumnCount());
            assertEquals("id", md.getColumnName(1));
            assertEquals(Types.BIGINT, md.getColumnType(1));
            assertEquals(Types.VARCHAR, md.getColumnType(2), "inferred from the non-NULL values");
            assertEquals("java.lang.Long", md.getColumnClassName(1));
            List<String> seen = new ArrayList<>();
            while (rs.next()) {
                long id = rs.getLong(1);
                String name = rs.getString("name");
                seen.add(id + "=" + (rs.wasNull() ? "NULL" : name));
                assertEquals(rs.getRow(), (int) id);
            }
            assertEquals(List.of("1=a", "2=NULL", "3=c"), seen);
            assertFalse(st.getMoreResults());
            assertEquals(-1, st.getUpdateCount());
        }
        finish(server);
    }

    @Test
    void preparedStatementBindsTypedParameters() throws Exception {
        ConformanceServer server = vectorCase("prepare_execute");
        try (Connection c = DriverManager.getConnection(url(server, "?user=" + ConformanceServer.username()),
                passwordOnly());
             PreparedStatement ps = c.prepareStatement(
                 "SELECT * FROM t WHERE a = ? AND b = ? AND c = ? AND d = ? AND e = ? AND f = ?")) {
            assertEquals(6, ps.getParameterMetaData().getParameterCount());
            ps.setInt(1, 7);
            ps.setString(2, "o'neil");
            ps.setDouble(3, 2.5);
            ps.setBoolean(4, true);
            ps.setNull(5, Types.VARCHAR);
            SQLException missing = assertThrows(SQLException.class, ps::executeQuery);
            assertEquals("07001", missing.getSQLState());
            ps.setBytes(6, new byte[] { (byte) 0xde, (byte) 0xad });
            try (ResultSet rs = ps.executeQuery()) {
                assertTrue(rs.next());
                assertTrue(rs.getBoolean("ok"));
                assertEquals(Boolean.TRUE, rs.getObject(1));
            }
            assertEquals("07009", assertThrows(SQLException.class, () -> ps.setInt(7, 1)).getSQLState());
            assertThrows(SQLException.class, () -> ps.executeQuery("SELECT 1"));
        }
        finish(server);
    }

    static Properties passwordOnly() {
        Properties p = new Properties();
        p.setProperty("password", ConformanceServer.password());
        return p;
    }

    @Test
    void executeBatchIsOneRoundTrip() throws Exception {
        ConformanceServer server = vectorCase("execute_batch");
        try (Connection c = DriverManager.getConnection(url(server, ""), creds());
             PreparedStatement ps = c.prepareStatement("INSERT INTO t (id, name) VALUES (?, ?)")) {
            ps.setLong(1, 1);
            ps.setString(2, "x");
            ps.addBatch();
            ps.setObject(1, 2);
            ps.setObject(2, "y", Types.VARCHAR);
            ps.addBatch();
            ps.setLong(1, 3);
            ps.setNull(2, Types.VARCHAR);
            ps.addBatch();
            int[] counts = ps.executeBatch();
            assertArrayEquals(new int[] { Statement.SUCCESS_NO_INFO, Statement.SUCCESS_NO_INFO, Statement.SUCCESS_NO_INFO }, counts);
            assertEquals(3, ps.getLargeUpdateCount(), "the server's total");
            assertEquals(0, ps.executeBatch().length, "the batch was cleared");
        }
        finish(server);
        List<byte[]> reqs = server.requests();
        assertEquals(2, reqs.size(), "OP_PREPARE + ONE OP_EXECUTE_BATCH");
        assertEquals(7, reqs.get(1)[0]);
    }

    @Test
    void batchFailureIsABatchUpdateException() throws Exception {
        String sql = "INSERT INTO t (id) VALUES (?)";
        byte[] batch = ConformanceServer.batchRequest(3, QUORUM, new Object[] { 1L }, new Object[] { 1L });
        ConformanceServer server = new ConformanceServer("ok", List.of(
            ex(ConformanceServer.prepareRequest(sql), ConformanceServer.preparedResponse(3, 1)),
            ex(batch, ConformanceServer.errorResponse("unique violation: index \"pk\" already has 1 (batch row 2)"))));
        try (Connection c = DriverManager.getConnection(url(server, ""), creds());
             PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setLong(1, 1);
            ps.addBatch();
            ps.addBatch();
            BatchUpdateException e = assertThrows(BatchUpdateException.class, ps::executeBatch);
            assertEquals("23505", e.getSQLState());
            assertInstanceOf(SQLIntegrityConstraintViolationException.class, e.getCause());
        }
        finish(server);
    }

    @Test
    void updateCountsAndDdl() throws Exception {
        ConformanceServer server = new ConformanceServer("ok", List.of(
            query("UPDATE t SET x = 1", ConformanceServer.mutationResponse(42)),
            query("CREATE TABLE t (PRIMARY KEY (id))", ConformanceServer.ddlResponse()),
            query("SELECT 1", ConformanceServer.rowsResponse(new String[] { "x" }, new Object[] { 1L }))));
        try (Connection c = DriverManager.getConnection(url(server, ""), creds());
             Statement st = c.createStatement()) {
            assertEquals(42, st.executeUpdate("UPDATE t SET x = 1"));
            assertEquals(0, st.executeUpdate("CREATE TABLE t (PRIMARY KEY (id))"));
            SQLException e = assertThrows(SQLException.class, () -> st.executeUpdate("SELECT 1"));
            assertEquals("21000", e.getSQLState());
        }
        finish(server);
    }

    @Test
    void multipleResultSets() throws Exception {
        ConformanceServer server = vectorCase("result_sets");
        try (Connection c = DriverManager.getConnection(url(server, ""), creds());
             Statement st = c.createStatement()) {
            assertTrue(st.execute("CALL p()"));
            ResultSet a = st.getResultSet();
            assertTrue(a.next());
            assertEquals(1, a.getInt("a"));
            assertTrue(a.next());
            assertTrue(st.getMoreResults());
            assertTrue(a.isClosed());
            ResultSet b = st.getResultSet();
            assertTrue(b.next());
            assertEquals("x", b.getString("b"));
            assertNull(b.getString("c"));
            assertTrue(b.wasNull());
            assertFalse(st.getMoreResults());
        }
        finish(server);
    }

    /** Every result set of the last execution as "label:cells|label:cells", walked with getMoreResults. */
    static String sets(Statement st) throws SQLException {
        StringBuilder out = new StringBuilder();
        do {
            ResultSet rs = st.getResultSet();
            if (out.length() > 0) out.append('|');
            out.append(rs.getMetaData().getColumnLabel(1)).append(':');
            while (rs.next()) out.append(rs.getString(1));
        } while (st.getMoreResults());
        return out.toString();
    }

    @Test
    void fetchSizeStreamsACallAndItsResultSetsComeBackAsWithout() throws Exception {
        // A CALL whose body EMITs is answered with ONE ResultSets frame even
        // to a stream request; with a fetch size the sets must surface just
        // as the buffered path's do, and the connection stay usable.
        byte[] twoSets = ConformanceServer.resultSetsResponse(
            ConformanceServer.rowsResponse(new String[] { "a" }, new Object[] { "x" }, new Object[] { "y" }),
            ConformanceServer.rowsResponse(new String[] { "b" }, new Object[] { "z" }));
        ConformanceServer server = new ConformanceServer("ok", List.of(
            ex(ConformanceServer.streamRequest("CALL report()", QUORUM), twoSets),
            ex(ConformanceServer.streamRequest("CALL report()", QUORUM), twoSets),
            ex(ConformanceServer.streamRequest("SELECT 1", QUORUM), ConformanceServer.rowsHeaderResponse("x"),
                ConformanceServer.rowsChunkResponse(new Object[] { 1L }), ConformanceServer.rowsEndResponse())));
        try (Connection c = DriverManager.getConnection(url(server, "?fetch_size=10"), creds())) {
            try (Statement st = c.createStatement()) {
                assertTrue(st.execute("CALL report()"));
                ResultSet a = st.getResultSet();
                assertTrue(a.next());
                assertEquals("x", a.getString("a"));
                // Materialised, like every set of a buffered CALL: kept open
                // past getMoreResults, and it knows its last row.
                assertTrue(st.getMoreResults(Statement.KEEP_CURRENT_RESULT));
                assertFalse(a.isClosed());
                assertTrue(a.next());
                assertTrue(a.isLast());
                assertEquals("y", a.getString(1));
                ResultSet b = st.getResultSet();
                assertTrue(b.next());
                assertEquals("z", b.getString("b"));
                assertFalse(st.getMoreResults());
                assertEquals(-1, st.getUpdateCount());
            }
            // A PreparedStatement without parameters streams the same request.
            try (PreparedStatement ps = c.prepareStatement("CALL report()")) {
                assertTrue(ps.execute());
                assertEquals("a:xy|b:z", sets(ps));
            }
            // Nothing was left on the socket: the next statement, streamed
            // too (the URL's fetch size), reads its own answer.
            try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT 1")) {
                assertTrue(rs.next());
                assertEquals(1, rs.getInt(1));
            }
        }
        finish(server);
    }

    @Test
    void fetchSizeStreams() throws Exception {
        ConformanceServer server = vectorCase("stream_rows");
        try (Connection c = DriverManager.getConnection(url(server, "?fetch_size=500"), creds());
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT id, name FROM t")) {
            assertEquals(500, st.getFetchSize());
            int n = 0;
            while (rs.next()) n++;
            assertEquals(3, n);
            assertThrows(SQLFeatureNotSupportedException.class, rs::isLast);
        }
        finish(server);

        ConformanceServer failing = vectorCase("stream_error_after_header");
        try (Connection c = DriverManager.getConnection(url(failing, ""), creds());
             Statement st = c.createStatement()) {
            st.setFetchSize(1);
            ResultSet rs = st.executeQuery("SELECT id, name FROM t");
            assertTrue(rs.next());
            assertTrue(rs.next());
            SQLException e = assertThrows(SQLException.class, rs::next);
            assertTrue(e.getMessage().contains("scan budget exceeded"));
            assertEquals("54000", e.getSQLState());
        }
        finish(failing);
    }

    @Test
    void fetchSizeStreamsAPreparedQueryWithItsParameters() throws Exception {
        ConformanceServer server = vectorCase("stream_params");
        try (Connection c = DriverManager.getConnection(url(server, "?fetch_size=100"), creds());
             PreparedStatement ps = c.prepareStatement(
                 "SELECT id, name FROM t WHERE a = ? AND b = ? AND c = ? AND d = ? AND e = ? AND f = ?")) {
            ps.setInt(1, 7);
            ps.setString(2, "o'neil");
            ps.setDouble(3, 2.5);
            ps.setBoolean(4, true);
            ps.setNull(5, Types.VARCHAR);
            ps.setBytes(6, new byte[] { (byte) 0xde, (byte) 0xad });
            List<String> seen = new ArrayList<>();
            try (ResultSet rs = ps.executeQuery()) {
                assertThrows(SQLFeatureNotSupportedException.class, rs::isLast, "a streamed result set");
                while (rs.next()) seen.add(rs.getLong("id") + "=" + rs.getString("name"));
            }
            assertEquals(List.of("1=a", "2=null", "3=c"), seen);
        }
        finish(server);
        assertEquals(1, server.requests().size(), "one OP_QUERY_STREAM_PARAMS, no prepare");
    }

    @Test
    void parameterisedStatementsStreamOnlyWhereTheyCan() throws Exception {
        String insert = "INSERT INTO t (id) VALUES (?)";
        String select = "SELECT id FROM t WHERE id > ?";

        // A write keeps the prepared path (its statement id is reused); a query streams.
        ConformanceServer current = new ConformanceServer("ok", List.of(
            ex(ConformanceServer.prepareRequest(insert), ConformanceServer.preparedResponse(2, 1)),
            ex(ConformanceServer.executeRequest(2, QUORUM, 1L), ConformanceServer.mutationResponse(1)),
            ex(ConformanceServer.streamRequest(select, QUORUM, 6L), ConformanceServer.rowsHeaderResponse("id"),
                ConformanceServer.rowsChunkResponse(new Object[] { 7L }), ConformanceServer.rowsEndResponse())));
        try (Connection c = DriverManager.getConnection(url(current, "?fetch_size=10"), creds());
             PreparedStatement w = c.prepareStatement(insert);
             PreparedStatement r = c.prepareStatement(select)) {
            w.setLong(1, 1);
            assertEquals(1, w.executeUpdate());
            r.setLong(1, 6);
            try (ResultSet rs = r.executeQuery()) {
                assertTrue(rs.next());
                assertEquals(7, rs.getLong(1));
                assertFalse(rs.next());
            }
        }
        finish(current);

        // A server older than 0.330 refuses the opcode: the query runs prepared,
        // and the refusal is remembered, so the next execution goes straight there.
        ConformanceServer old = new ConformanceServer("ok", List.of(
            ex(ConformanceServer.streamRequest(select, QUORUM, 6L),
                ConformanceServer.errorResponse("protocol error: malformed message: unknown opcode")),
            ex(ConformanceServer.prepareRequest(select), ConformanceServer.preparedResponse(4, 1)),
            ex(ConformanceServer.executeRequest(4, QUORUM, 6L),
                ConformanceServer.rowsResponse(new String[] { "id" }, new Object[] { 7L })),
            ex(ConformanceServer.executeRequest(4, QUORUM, 7L),
                ConformanceServer.rowsResponse(new String[] { "id" }, new Object[] { 8L }))));
        try (Connection c = DriverManager.getConnection(url(old, "?fetch_size=10"), creds());
             PreparedStatement r = c.prepareStatement(select)) {
            for (long id = 6; id <= 7; id++) {
                r.setLong(1, id);
                try (ResultSet rs = r.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(id + 1, rs.getLong(1));
                    assertTrue(rs.isLast(), "materialised");
                }
            }
        }
        finish(old);

        // A placeholder the server's grammar refuses: as with a prepared
        // statement, client-side binding still serves it — and this
        // statement does not try to stream its parameters again.
        String interval = "SELECT id FROM t WHERE at > now() - INTERVAL ?";
        byte[] refused = ConformanceServer.errorResponse("parse error: expected an interval literal");
        ConformanceServer parse = new ConformanceServer("ok", List.of(
            ex(ConformanceServer.streamRequest(interval, QUORUM, "1 day"), refused),
            ex(ConformanceServer.prepareRequest(interval), refused),
            query("SELECT id FROM t WHERE at > now() - INTERVAL '1 day'",
                ConformanceServer.rowsResponse(new String[] { "id" }, new Object[] { 9L })),
            ex(ConformanceServer.prepareRequest(interval), refused),
            query("SELECT id FROM t WHERE at > now() - INTERVAL '2 days'",
                ConformanceServer.rowsResponse(new String[] { "id" }, new Object[] { 10L }))));
        try (Connection c = DriverManager.getConnection(url(parse, "?fetch_size=10"), creds());
             PreparedStatement r = c.prepareStatement(interval)) {
            long want = 9;
            for (String ago : new String[] { "1 day", "2 days" }) {
                r.setString(1, ago);
                try (ResultSet rs = r.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(want++, rs.getLong(1));
                }
            }
        }
        finish(parse);

        assertTrue(SkaidbPreparedStatement.isQuery("SELECT 1"));
        assertTrue(SkaidbPreparedStatement.isQuery("  /* why */ (select a FROM t) UNION (SELECT b FROM u)"));
        assertTrue(SkaidbPreparedStatement.isQuery("-- recent\nWITH r AS (SELECT 1) SELECT * FROM r"));
        assertFalse(SkaidbPreparedStatement.isQuery("INSERT INTO t (id) VALUES (?)"));
        assertFalse(SkaidbPreparedStatement.isQuery("CALL p(?)"));
        assertFalse(SkaidbPreparedStatement.isQuery("SELECTED"));
        assertFalse(SkaidbPreparedStatement.isQuery(""));
    }

    // ---- errors -------------------------------------------------------------------------

    @Test
    void errorsMapToSqlStates() throws Exception {
        ConformanceServer server = vectorCase("query_error_then_reuse");
        try (Connection c = DriverManager.getConnection(url(server, ""), creds());
             Statement st = c.createStatement()) {
            SQLException e = assertThrows(SQLException.class, () -> st.executeQuery("SELECT nope"));
            assertTrue(e.getMessage().contains("boom"));
            assertEquals("HY000", e.getSQLState());
            ResultSet rs = st.executeQuery("SELECT 1");
            assertTrue(rs.next(), "the connection survives a statement error");
        }
        finish(server);

        ConformanceServer unknown = vectorCase("query_error");
        try (Connection c = DriverManager.getConnection(url(unknown, ""), creds())) {
            SQLException e = assertThrows(SQLException.class, () -> c.createStatement().executeQuery("SELECT nope"));
            assertInstanceOf(SQLSyntaxErrorException.class, e);
            assertEquals("42703", e.getSQLState());
        }
        finish(unknown);

        for (String outcome : new String[] { "denied", "bad_server_signature" }) {
            ConformanceServer s = new ConformanceServer(outcome, List.of());
            SQLException e = assertThrows(SQLException.class, () -> DriverManager.getConnection(url(s, ""), creds()));
            assertInstanceOf(SQLInvalidAuthorizationSpecException.class, e, outcome);
            assertEquals("28000", e.getSQLState());
            finish(s);
        }

        int dead;
        try (ServerSocket s = new ServerSocket(0)) { dead = s.getLocalPort(); }
        SQLException down = assertThrows(SQLException.class,
            () -> DriverManager.getConnection("jdbc:skaidb://127.0.0.1:" + dead, creds()));
        assertInstanceOf(SQLNonTransientConnectionException.class, down);
        assertEquals("08001", down.getSQLState());
    }

    @Test
    void serverMessagesMapToSubclasses() {
        Object[][] table = {
            { "unique violation: index \"u\" already has 1", SQLIntegrityConstraintViolationException.class, "23505" },
            { "not null violation: column \"a\" of table \"t\" is null", SQLIntegrityConstraintViolationException.class, "23502" },
            { "foreign key violation: constraint \"fk\": x", SQLIntegrityConstraintViolationException.class, "23503" },
            { "check violation: constraint \"c\" of table \"t\": x", SQLIntegrityConstraintViolationException.class, "23514" },
            { "permission denied: Select on Table(\"t\")", SQLSyntaxErrorException.class, "42501" },
            { "parse error: unexpected token", SQLSyntaxErrorException.class, "42601" },
            { "table \"nope\" does not exist", SQLSyntaxErrorException.class, "42P01" },
            { "no such table: nope", SQLSyntaxErrorException.class, "42P01" },
            { "type error: unknown function version()", SQLSyntaxErrorException.class, "42883" },
            { "connection is closed", SQLNonTransientConnectionException.class, "08003" },
            // The scan budget as a server words it, and as the conformance vectors do.
            { "resource limit: scan budget exceeded (2 rows examined): narrow the filter, add a covering index, "
                + "or raise storage.scan_row_budget [table app.notes]", java.sql.SQLNonTransientException.class, "54000" },
            { "scan budget exceeded", java.sql.SQLNonTransientException.class, "54000" },
            { "something else", SQLException.class, "HY000" },
        };
        for (Object[] row : table) {
            SQLException e = Errors.map(new Skaidb.SkaidbException((String) row[0]));
            assertEquals(row[1], e.getClass(), (String) row[0]);
            assertEquals(row[2], e.getSQLState(), (String) row[0]);
        }
        SQLException timeout = Errors.map(new Skaidb.SkaidbException("query failed: Read timed out",
            new java.net.SocketTimeoutException("Read timed out")));
        assertInstanceOf(java.sql.SQLTimeoutException.class, timeout);
        SQLException broken = Errors.map(new Skaidb.SkaidbException("query failed: reset", new java.io.IOException("reset")));
        assertInstanceOf(java.sql.SQLRecoverableException.class, broken);
        assertEquals("08006", broken.getSQLState());
        SQLException conflict = Errors.map(new Skaidb.TransactionConflictException("transaction conflict: a row of table t"));
        assertEquals(SQLTransactionRollbackException.class, conflict.getClass());
        assertEquals("40001", conflict.getSQLState());
    }

    // ---- transactions, DataSource, metadata ------------------------------------------------

    @Test
    void transactionsBeginLazilyAndCommit() throws Exception {
        ConformanceServer server = new ConformanceServer("ok", List.of(
            query("BEGIN", ConformanceServer.ddlResponse()),
            query("INSERT INTO t (id) VALUES (1)", ConformanceServer.mutationResponse(1)),
            query("COMMIT", ConformanceServer.ddlResponse()),
            query("BEGIN", ConformanceServer.ddlResponse()),
            query("INSERT INTO t (id) VALUES (2)", ConformanceServer.mutationResponse(1)),
            query("ROLLBACK", ConformanceServer.ddlResponse()),
            query("BEGIN", ConformanceServer.ddlResponse()),
            query("INSERT INTO t (id) VALUES (3)", ConformanceServer.mutationResponse(1)),
            query("ROLLBACK", ConformanceServer.ddlResponse())));
        try (Connection c = DriverManager.getConnection(url(server, ""), creds())) {
            assertTrue(c.getAutoCommit());
            assertThrows(SQLException.class, c::commit, "commit with autocommit on");
            c.setAutoCommit(false);
            c.commit();   // nothing open yet: no round trip
            Statement st = c.createStatement();
            assertEquals(1, st.executeUpdate("INSERT INTO t (id) VALUES (1)"));
            c.commit();
            assertEquals(1, st.executeUpdate("INSERT INTO t (id) VALUES (2)"));
            c.rollback();
            assertEquals(1, st.executeUpdate("INSERT INTO t (id) VALUES (3)"));
            assertThrows(SQLFeatureNotSupportedException.class, c::setSavepoint);
            assertEquals(Connection.TRANSACTION_READ_COMMITTED, c.getTransactionIsolation());
        }   // close() rolls the open transaction back
        finish(server);

        ConformanceServer atomic = new ConformanceServer("ok", List.of(
            query("BEGIN ATOMIC", ConformanceServer.ddlResponse()),
            query("DELETE FROM t", ConformanceServer.mutationResponse(2)),
            query("COMMIT", ConformanceServer.ddlResponse())));
        try (Connection c = DriverManager.getConnection(url(atomic, "?transaction=atomic"), creds())) {
            c.setAutoCommit(false);
            c.createStatement().executeUpdate("DELETE FROM t");
            c.setAutoCommit(true);   // commits
        }
        finish(atomic);
    }

    @Test
    void aCommitConflictIsATransactionRollbackAndTheConnectionGoesOn() throws Exception {
        String conflict = "transaction conflict: a row of table t was changed by another writer "
            + "after the transaction began — nothing was committed; run the transaction again";
        ConformanceServer server = new ConformanceServer("ok", List.of(
            query("BEGIN", ConformanceServer.ddlResponse()),
            query("UPDATE t SET n = n + 1 WHERE id = 1", ConformanceServer.mutationResponse(1)),
            query("COMMIT", ConformanceServer.errorResponse(conflict)),
            query("BEGIN", ConformanceServer.ddlResponse()),
            query("UPDATE t SET n = n + 1 WHERE id = 1", ConformanceServer.mutationResponse(1)),
            query("COMMIT", ConformanceServer.ddlResponse())));
        try (Connection c = DriverManager.getConnection(url(server, ""), creds())) {
            c.setAutoCommit(false);
            Statement st = c.createStatement();
            assertEquals(1, st.executeUpdate("UPDATE t SET n = n + 1 WHERE id = 1"));
            SQLException e = assertThrows(SQLException.class, c::commit);
            assertEquals(SQLTransactionRollbackException.class, e.getClass());
            assertEquals("40001", e.getSQLState());
            assertEquals(conflict, e.getMessage());
            assertInstanceOf(Skaidb.TransactionConflictException.class, e.getCause());
            // The refused commit ended the transaction: the same connection
            // opens the next one, and running it again goes through.
            assertEquals(1, st.executeUpdate("UPDATE t SET n = n + 1 WHERE id = 1"));
            c.commit();
            assertEquals(0, c.unwrap(Skaidb.Connection.class).reconnects(), "never re-dialled");
        }
        finish(server);
    }

    /** A statement of a transaction, in one of the forms JDBC runs one. */
    interface TransactionStep {
        void run(Connection c, Statement st) throws SQLException;
    }

    @Test
    void noStatementOfATransactionRunsOnANewSessionAfterTheConnectionIsLost() throws Exception {
        String insert = "INSERT INTO t (id) VALUES (2)";
        String prepared = "INSERT INTO t (id) VALUES (?)";
        Map<String, TransactionStep> steps = new java.util.LinkedHashMap<>();
        steps.put("a Statement", (c, st) -> st.executeUpdate(insert));
        steps.put("a query", (c, st) -> st.executeQuery("SELECT id FROM t"));
        steps.put("a PreparedStatement", (c, st) -> {
            PreparedStatement ps = c.prepareStatement(prepared);
            ps.setInt(1, 2);
            ps.executeUpdate();
        });
        steps.put("a Statement batch", (c, st) -> {
            st.addBatch(insert);
            st.addBatch("INSERT INTO t (id) VALUES (3)");
            st.executeBatch();
        });
        steps.put("a PreparedStatement batch", (c, st) -> {
            PreparedStatement ps = c.prepareStatement(prepared);
            ps.setInt(1, 2);
            ps.addBatch();
            ps.setInt(1, 3);
            ps.addBatch();
            ps.executeBatch();
        });
        steps.put("a streamed Statement", (c, st) -> {
            st.setFetchSize(100);
            st.executeQuery("SELECT id FROM t");
        });
        steps.put("a streamed PreparedStatement", (c, st) -> {
            PreparedStatement ps = c.prepareStatement("SELECT id FROM t WHERE id > ?");
            ps.setFetchSize(100);
            ps.setInt(1, 0);
            ps.executeQuery();
        });
        steps.put("commit()", (c, st) -> c.commit());
        steps.put("setAutoCommit(true)", (c, st) -> c.setAutoCommit(true));
        refusedInALostTransaction(steps);
    }

    @Test
    void metadataAndCatalogCallsInALostTransactionDoNotReDial() throws Exception {
        // Reads and a USE: nothing they could write, but a re-dial for them
        // is still a new session behind the transaction's back (PROTOCOL.md
        // §6 rule 7) — and what they answer there is not what the
        // transaction saw.
        Map<String, TransactionStep> steps = new java.util.LinkedHashMap<>();
        steps.put("getMetaData().getTables", (c, st) -> c.getMetaData().getTables(null, null, "%", null));
        steps.put("getMetaData().getCatalogs", (c, st) -> c.getMetaData().getCatalogs());
        steps.put("getMetaData().getColumns", (c, st) -> c.getMetaData().getColumns(null, null, "t", "%"));
        steps.put("getMetaData().getPrimaryKeys", (c, st) -> c.getMetaData().getPrimaryKeys(null, null, "t"));
        steps.put("getMetaData().getIndexInfo", (c, st) -> c.getMetaData().getIndexInfo(null, null, "t", false, false));
        steps.put("getCatalog()", (c, st) -> c.getCatalog());
        steps.put("setCatalog", (c, st) -> c.setCatalog("other"));
        refusedInALostTransaction(steps);
    }

    /**
     * Each step, tried as the next thing a transaction does after its
     * connection was lost: refused with SQLState 40003, nothing sent, no
     * re-dial; the connection then goes on with a new transaction.
     */
    static void refusedInALostTransaction(Map<String, TransactionStep> steps) throws Exception {
        String update = "UPDATE t SET n = n + 1 WHERE id = 1";
        String insert = "INSERT INTO t (id) VALUES (2)";
        for (Map.Entry<String, TransactionStep> step : steps.entrySet()) {
            String name = step.getKey();
            ConformanceServer server = ConformanceServer.sessions(List.of(
                // The server goes away under the transaction's second statement ...
                List.of(query("BEGIN", ConformanceServer.ddlResponse()),
                    query(update, ConformanceServer.mutationResponse(1)),
                    query(insert).thenHangUp()),
                // ... and whoever dials next finds a session with no transaction open.
                List.of(query("BEGIN", ConformanceServer.ddlResponse()),
                    query("SELECT 1", ConformanceServer.rowsResponse(new String[] { "x" }, new Object[] { 1L })),
                    query("ROLLBACK", ConformanceServer.ddlResponse()))));
            try (Connection c = DriverManager.getConnection(url(server, ""), creds())) {
                c.setAutoCommit(false);
                Statement st = c.createStatement();
                assertEquals(1, st.executeUpdate(update));
                SQLException broke = assertThrows(SQLException.class, () -> st.executeUpdate(insert), name);
                assertEquals(SQLRecoverableException.class, broke.getClass(), name);
                assertEquals("08006", broke.getSQLState(), name);

                // The application carries on: the statement is refused, not
                // sent on a re-dialled session, where it would be committed
                // on its own.
                SQLException lost = assertThrows(SQLException.class, () -> step.getValue().run(c, st), name);
                assertEquals(1, server.connections(), name + " re-dialled");
                assertEquals(SQLTransactionRollbackException.class, lost.getClass(), name + ": " + lost);
                assertEquals("40003", lost.getSQLState(), name);
                assertEquals(0, c.unwrap(Skaidb.Connection.class).reconnects(), name);
                c.rollback();   // nothing left to roll back: no round trip
                assertEquals(1, server.connections(), name + ": rollback() re-dialled");

                // The connection goes on: its next statement opens a new
                // transaction on a new session.
                c.setAutoCommit(false);
                assertTrue(c.createStatement().executeQuery("SELECT 1").next(), name);
                assertEquals(1, c.unwrap(Skaidb.Connection.class).reconnects(), name);
            }   // close() rolls the new transaction back
            assertNull(server.finish(), name);
            assertEquals(3, server.requests(0).size(), name + ": BEGIN and the two statements, nothing else");
            assertEquals(3, server.requests(1).size(), name + ": the next transaction only");
        }
    }

    @Test
    void rollbackAfterTheLossSendsNothingAndTheConnectionGoesOn() throws Exception {
        String update = "UPDATE t SET n = n + 1 WHERE id = 1";
        String insert = "INSERT INTO t (id) VALUES (2)";
        ConformanceServer server = ConformanceServer.sessions(List.of(
            List.of(query("BEGIN", ConformanceServer.ddlResponse()),
                query(update, ConformanceServer.mutationResponse(1)),
                query(insert).thenHangUp()),
            List.of(query("BEGIN", ConformanceServer.ddlResponse()),
                query(insert, ConformanceServer.mutationResponse(1)),
                query("COMMIT", ConformanceServer.ddlResponse()))));
        try (Connection c = DriverManager.getConnection(url(server, ""), creds())) {
            c.setAutoCommit(false);
            Statement st = c.createStatement();
            assertEquals(1, st.executeUpdate(update));
            assertEquals("08006", assertThrows(SQLException.class, () -> st.executeUpdate(insert)).getSQLState());
            // The application does what it should: it rolls back. The
            // server discarded the transaction with the connection, so
            // there is nothing to send and nothing to dial for.
            c.rollback();
            assertEquals(1, server.connections(), "rollback() re-dialled");
            // The next transaction is a transaction: its BEGIN first, on the new session.
            assertEquals(1, st.executeUpdate(insert));
            c.commit();
            assertEquals(1, c.unwrap(Skaidb.Connection.class).reconnects());
        }
        finish(server);
        assertEquals(3, server.requests(1).size());
    }

    @Test
    void aBeginSentThroughAStatementIsATransactionToo() throws Exception {
        // autoCommit stays on: the application writes its transaction itself.
        String row1 = "INSERT INTO t (id) VALUES (1)";
        String row2 = "INSERT INTO t (id) VALUES (2)";
        String row3 = "INSERT INTO t (id) VALUES (3)";
        String count = "SELECT count(*) FROM t";
        for (String end : new String[] { "COMMIT", "ROLLBACK" }) {
            ConformanceServer server = ConformanceServer.sessions(List.of(
                List.of(query("BEGIN", ConformanceServer.ddlResponse()),
                    query(row1, ConformanceServer.mutationResponse(1)),
                    query(row2).thenHangUp()),
                List.of(query(count, ConformanceServer.rowsResponse(new String[] { "count" }, new Object[] { 0L })))));
            try (Connection c = DriverManager.getConnection(url(server, ""), creds());
                 Statement st = c.createStatement()) {
                st.execute("BEGIN");
                assertEquals(1, st.executeUpdate(row1));
                assertEquals("08006", assertThrows(SQLException.class, () -> st.executeUpdate(row2)).getSQLState());
                // Not sent on a new session, where it would be committed on its own.
                SQLException lost = assertThrows(SQLException.class, () -> st.executeUpdate(row3), end);
                assertEquals(SQLTransactionRollbackException.class, lost.getClass(), end + ": " + lost);
                assertEquals("40003", lost.getSQLState(), end);
                assertEquals(1, server.connections(), end + ": a statement of the transaction re-dialled");
                if (end.equals("COMMIT")) {
                    SQLException commit = assertThrows(SQLException.class, () -> st.execute("COMMIT"));
                    assertEquals("40003", commit.getSQLState(), commit.toString());
                    assertTrue(commit.getMessage().contains("nothing was committed"), commit.getMessage());
                } else {
                    st.execute("ROLLBACK");   // it is rolled back: the server discarded it
                }
                assertEquals(1, server.connections(), end + " was sent on a new session");
                // Ended: the next statement is an ordinary one, on a new session.
                try (ResultSet rs = st.executeQuery(count)) {
                    assertTrue(rs.next());
                    assertEquals(0, rs.getLong(1), end + ": none of the rows exists");
                }
                assertEquals(1, c.unwrap(Skaidb.Connection.class).reconnects(), end);
            }
            assertNull(server.finish(), end);
            assertEquals(3, server.requests(0).size(), end);
            assertEquals(1, server.requests(1).size(), end + ": nothing of the transaction reached the new session");
        }
    }

    // ---- a connection the server closed while it sat idle ---------------------------------

    /** How long the tests give the server's close to reach the client. */
    static final long ARRIVES = 100;

    @Test
    void aConnectionClosedWhileIdleCostsNoStatement() throws Exception {
        String insert = "INSERT INTO t (id) VALUES (2)";
        String prepared = "INSERT INTO t (id) VALUES (?)";
        byte[] one = ConformanceServer.rowsResponse(new String[] { "x" }, new Object[] { 1L });
        Map<String, TransactionStep> steps = new java.util.LinkedHashMap<>();
        Map<String, List<ConformanceServer.Exchange>> scripts = new java.util.LinkedHashMap<>();
        steps.put("a Statement", (c, st) -> assertEquals(1, st.executeUpdate(insert)));
        scripts.put("a Statement", List.of(query(insert, ConformanceServer.mutationResponse(1))));
        steps.put("a query", (c, st) -> assertTrue(st.executeQuery("SELECT 1").next()));
        scripts.put("a query", List.of(query("SELECT 1", one)));
        steps.put("a PreparedStatement", (c, st) -> {
            PreparedStatement ps = c.prepareStatement(prepared);
            ps.setLong(1, 2);
            assertEquals(1, ps.executeUpdate());
        });
        scripts.put("a PreparedStatement", List.of(
            ex(ConformanceServer.prepareRequest(prepared), ConformanceServer.preparedResponse(1, 1)),
            ex(ConformanceServer.executeRequest(1, QUORUM, 2L), ConformanceServer.mutationResponse(1))));
        steps.put("a streamed Statement", (c, st) -> {
            st.setFetchSize(100);
            try (ResultSet rs = st.executeQuery("SELECT id FROM t")) {
                assertTrue(rs.next());
                assertFalse(rs.next());
            }
        });
        scripts.put("a streamed Statement", List.of(streamOfT(ConformanceServer.rowsEndResponse())));
        steps.put("isValid", (c, st) -> assertTrue(c.isValid(2)));
        scripts.put("isValid", List.of(query("SELECT 1", one)));
        steps.put("getMetaData().getCatalogs", (c, st) -> assertTrue(c.getMetaData().getCatalogs().next()));
        scripts.put("getMetaData().getCatalogs", List.of(query("SHOW DATABASES",
            ConformanceServer.rowsResponse(new String[] { "database", "current" }, new Object[] { "default", "*" }))));
        steps.put("the first statement of a transaction", (c, st) -> {
            c.setAutoCommit(false);
            assertEquals(1, st.executeUpdate(insert));
            c.commit();
        });
        scripts.put("the first statement of a transaction", List.of(query("BEGIN", ConformanceServer.ddlResponse()),
            query(insert, ConformanceServer.mutationResponse(1)), query("COMMIT", ConformanceServer.ddlResponse())));
        for (Map.Entry<String, TransactionStep> step : steps.entrySet()) {
            String name = step.getKey();
            ConformanceServer server = ConformanceServer.sessions(List.of(
                // Handshake and Hello; then the server stops sending and reads on.
                List.of(ConformanceServer.idle().thenHalfClose()),
                scripts.get(name)));
            try (Connection c = DriverManager.getConnection(url(server, ""), creds());
                 Statement st = c.createStatement()) {
                assertTrue(server.awaitHalfClosed(1, 5_000), name);
                Thread.sleep(ARRIVES);
                step.getValue().run(c, st);
                assertEquals(1, c.unwrap(Skaidb.Connection.class).reconnects(), name);
            }
            assertNull(server.finish(), name);
            assertEquals(0, server.bytesAfterHalfClose(0), name + ": bytes written to the connection the server had closed");
        }
    }

    @Test
    void insideATransactionAConnectionClosedWhileIdleIsTheTransactionLost() throws Exception {
        String update = "UPDATE t SET n = n + 1 WHERE id = 1";
        String insert = "INSERT INTO t (id) VALUES (2)";
        Map<String, TransactionStep> steps = new java.util.LinkedHashMap<>();
        steps.put("a Statement", (c, st) -> st.executeUpdate(insert));
        steps.put("a PreparedStatement", (c, st) -> {
            PreparedStatement ps = c.prepareStatement("INSERT INTO t (id) VALUES (?)");
            ps.setLong(1, 2);
            ps.executeUpdate();
        });
        steps.put("a streamed Statement", (c, st) -> {
            st.setFetchSize(100);
            st.executeQuery("SELECT id FROM t");
        });
        steps.put("getMetaData().getTables", (c, st) -> c.getMetaData().getTables(null, null, "%", null));
        steps.put("commit()", (c, st) -> c.commit());
        steps.put("setAutoCommit(true)", (c, st) -> c.setAutoCommit(true));
        for (Map.Entry<String, TransactionStep> step : steps.entrySet()) {
            String name = step.getKey();
            ConformanceServer server = ConformanceServer.sessions(List.of(
                List.of(query("BEGIN", ConformanceServer.ddlResponse()),
                    query(update, ConformanceServer.mutationResponse(1)).thenHalfClose()),
                List.of(query("BEGIN", ConformanceServer.ddlResponse()),
                    query("SELECT 1", ConformanceServer.rowsResponse(new String[] { "x" }, new Object[] { 1L })),
                    query("ROLLBACK", ConformanceServer.ddlResponse()))));
            try (Connection c = DriverManager.getConnection(url(server, ""), creds())) {
                c.setAutoCommit(false);
                Statement st = c.createStatement();
                assertEquals(1, st.executeUpdate(update));
                assertTrue(server.awaitHalfClosed(1, 5_000), name);
                Thread.sleep(ARRIVES);
                // Found gone before anything is sent: not replaced — a new
                // session would run this outside the transaction.
                SQLException lost = assertThrows(SQLException.class, () -> step.getValue().run(c, st), name);
                assertEquals(SQLTransactionRollbackException.class, lost.getClass(), name + ": " + lost);
                assertEquals("40003", lost.getSQLState(), name);
                assertEquals(1, server.connections(), name + " re-dialled");
                // That was the report of the loss, with or without a rollback() after it.
                if (!name.startsWith("a ")) c.rollback();   // nothing left to roll back: no round trip
                assertEquals(1, server.connections(), name + ": rollback() re-dialled");
                // The connection goes on with a new transaction, on a new session.
                c.setAutoCommit(false);
                assertTrue(c.createStatement().executeQuery("SELECT 1").next(), name);
                assertEquals(1, c.unwrap(Skaidb.Connection.class).reconnects(), name);
            }   // close() rolls the new transaction back
            assertNull(server.finish(), name);
            assertEquals(0, server.bytesAfterHalfClose(0), name + ": bytes written to the connection the server had closed");
            assertEquals(3, server.requests(1).size(), name + ": the next transaction only");
        }

        // rollback() is what the server did already: it succeeds, with nothing sent.
        ConformanceServer server = ConformanceServer.sessions(List.of(
            List.of(query("BEGIN", ConformanceServer.ddlResponse()),
                query(update, ConformanceServer.mutationResponse(1)).thenHalfClose()),
            List.of(query(insert, ConformanceServer.mutationResponse(1)))));
        try (Connection c = DriverManager.getConnection(url(server, ""), creds())) {
            c.setAutoCommit(false);
            Statement st = c.createStatement();
            assertEquals(1, st.executeUpdate(update));
            assertTrue(server.awaitHalfClosed(1, 5_000));
            Thread.sleep(ARRIVES);
            c.rollback();
            assertEquals(1, server.connections());
            c.setAutoCommit(true);
            assertEquals(1, st.executeUpdate(insert));
        }
        finish(server);
        assertEquals(0, server.bytesAfterHalfClose(0));
    }

    /** A stream of {@code SELECT id FROM t}: its header and first chunk, then {@code rest}. */
    static ConformanceServer.Exchange streamOfT(byte[]... rest) {
        List<byte[]> frames = new ArrayList<>(List.of(
            ConformanceServer.rowsHeaderResponse("id"), ConformanceServer.rowsChunkResponse(new Object[] { 1L })));
        frames.addAll(List.of(rest));
        return new ConformanceServer.Exchange(
            ConformanceServer.streamRequest("SELECT id FROM t", QUORUM), frames);
    }

    @Test
    void aStreamedResultSetLeftOpenKeepsTheTransactionItIsIn() throws Exception {
        String update = "UPDATE t SET n = n + 1 WHERE id = 1";
        String insert = "INSERT INTO t (id) VALUES (2)";
        byte[] chunk = ConformanceServer.rowsChunkResponse(new Object[] { 2L });

        // commit(): refused while the result set owns the wire, sent once it is closed.
        ConformanceServer committing = new ConformanceServer("ok", List.of(
            query("BEGIN", ConformanceServer.ddlResponse()),
            query(update, ConformanceServer.mutationResponse(1)),
            streamOfT(chunk, ConformanceServer.rowsEndResponse()),
            query("COMMIT", ConformanceServer.ddlResponse())));
        try (Connection c = DriverManager.getConnection(url(committing, ""), creds())) {
            c.setAutoCommit(false);
            Statement st = c.createStatement();
            assertEquals(1, st.executeUpdate(update));
            Statement reader = c.createStatement();
            reader.setFetchSize(100);
            ResultSet rs = reader.executeQuery("SELECT id FROM t");
            assertTrue(rs.next());
            // The connection is busy, as it would be outside a transaction — not lost.
            SQLException busy = assertThrows(SQLException.class, () -> st.executeUpdate(insert));
            assertEquals("HY010", busy.getSQLState(), busy.toString());
            busy = assertThrows(SQLException.class, c::commit);
            assertEquals("HY010", busy.getSQLState(), busy.toString());
            assertEquals(3, committing.requests().size(), "neither was sent");
            // Nothing was sent, so the transaction is still open: close the result set, commit.
            rs.close();
            c.commit();
            assertEquals(0, c.unwrap(Skaidb.Connection.class).reconnects());
        }   // nothing is open: close() makes no round trip
        finish(committing);
        assertEquals(4, committing.requests().size());

        // rollback(): ends the transaction and what it was reading.
        ConformanceServer rollingBack = new ConformanceServer("ok", List.of(
            query("BEGIN", ConformanceServer.ddlResponse()),
            query(update, ConformanceServer.mutationResponse(1)),
            streamOfT(chunk, ConformanceServer.rowsEndResponse()),
            query("ROLLBACK", ConformanceServer.ddlResponse()),
            query(insert, ConformanceServer.mutationResponse(1))));
        try (Connection c = DriverManager.getConnection(url(rollingBack, ""), creds())) {
            c.setAutoCommit(false);
            Statement st = c.createStatement();
            assertEquals(1, st.executeUpdate(update));
            Statement reader = c.createStatement();
            reader.setFetchSize(100);
            ResultSet rs = reader.executeQuery("SELECT id FROM t");
            assertTrue(rs.next());
            c.rollback();
            assertTrue(rs.isClosed());
            assertEquals(4, rollingBack.requests().size(), "ROLLBACK reached the server");
            // Nothing is open on the server: this statement is committed on its own.
            c.setAutoCommit(true);
            assertEquals(1, st.executeUpdate(insert));
        }
        finish(rollingBack);
        assertEquals(5, rollingBack.requests().size());

        // rollback() when the rest of the stream cannot be read off the wire:
        // the socket is closed, and the server drops the transaction with it.
        ConformanceServer stalled = ConformanceServer.sessions(List.of(
            List.of(query("BEGIN", ConformanceServer.ddlResponse()),
                query(update, ConformanceServer.mutationResponse(1)),
                streamOfT()),
            List.of(query(insert, ConformanceServer.mutationResponse(1)))));
        try (Connection c = DriverManager.getConnection(url(stalled, "?read_timeout=200"), creds())) {
            c.setAutoCommit(false);
            Statement st = c.createStatement();
            assertEquals(1, st.executeUpdate(update));
            Statement reader = c.createStatement();
            reader.setFetchSize(100);
            assertTrue(reader.executeQuery("SELECT id FROM t").next());
            c.rollback();
            assertTrue(stalled.awaitEnded(1, 2_000), "the transaction stayed open on a live socket");
            c.setAutoCommit(true);
            assertEquals(1, st.executeUpdate(insert));
            assertEquals(1, c.unwrap(Skaidb.Connection.class).reconnects());
        }
        finish(stalled);
        assertEquals(3, stalled.requests(0).size());
        assertEquals(1, stalled.requests(1).size());
    }

    @Test
    void isValidIsTrueWhileAStreamedResultSetIsOpen() throws Exception {
        byte[] chunk = ConformanceServer.rowsChunkResponse(new Object[] { 2L });
        ConformanceServer server = new ConformanceServer("ok", List.of(
            streamOfT(chunk, ConformanceServer.rowsEndResponse()),
            query("SELECT 1", ConformanceServer.rowsResponse(new String[] { "x" }, new Object[] { 1L }))));
        try (Connection c = DriverManager.getConnection(url(server, ""), creds());
             Statement st = c.createStatement()) {
            st.setFetchSize(100);
            ResultSet rs = st.executeQuery("SELECT id FROM t");
            assertTrue(rs.next());
            // The connection is healthy: it only cannot be asked anything
            // until its result set is read to the end or closed.
            assertTrue(c.isValid(1), "a connection that is streaming a result set is not an invalid one");
            assertEquals(1, server.requests().size(), "nothing was sent behind the stream");
            assertTrue(rs.next(), "and the stream was left as it was");
            assertEquals(2, rs.getLong(1));
            assertFalse(rs.next());
            // The wire is free again: isValid is the SELECT 1 round trip it always was.
            assertTrue(c.isValid(1));
            assertEquals(2, server.requests().size());
        }
        finish(server);

        // A stream that lost its connection is no longer open: the connection is not valid.
        ConformanceServer gone = new ConformanceServer("ok", List.of(streamOfT().thenHangUp()));
        try (Connection c = DriverManager.getConnection(url(gone, ""), creds());
             Statement st = c.createStatement()) {
            st.setFetchSize(100);
            ResultSet rs = st.executeQuery("SELECT id FROM t");
            assertTrue(rs.next());
            assertThrows(SQLException.class, rs::next);
            assertFalse(c.isValid(1));
            assertEquals(1, gone.connections(), "isValid does not re-dial");
        }
        finish(gone);
    }

    /** One way of putting a JDBC connection into database {@code app}. */
    static final class Entering {
        final String urlRest;
        /** What the driver sends for it, as the fake server's first exchange. */
        final ConformanceServer.Exchange sent;
        final TransactionStep how;
        Entering(String urlRest, ConformanceServer.Exchange sent, TransactionStep how) {
            this.urlRest = urlRest;
            this.sent = sent;
            this.how = how;
        }
    }

    @Test
    void theSessionDatabaseIsReEnteredAfterAReDial() throws Exception {
        String count = "SELECT count(*) FROM notes";
        String insert = "INSERT INTO notes (id) VALUES (4)";
        ConformanceServer.Exchange entersApp = query("USE \"app\"", ConformanceServer.ddlResponse());
        Map<String, Entering> ways = new java.util.LinkedHashMap<>();
        ways.put("the URL's database", new Entering("/app", entersApp, (c, st) -> { }));
        ways.put("setCatalog", new Entering("", entersApp, (c, st) -> c.setCatalog("app")));
        ways.put("USE through a Statement",
            new Entering("", query("USE app", ConformanceServer.ddlResponse()), (c, st) -> st.execute("USE app")));
        ways.put("USE with a comment through a Statement",
            new Entering("", query("USE app -- the app database", ConformanceServer.ddlResponse()),
                (c, st) -> st.execute("USE app -- the app database")));
        ways.put("USE through a PreparedStatement",
            new Entering("", query("use database app;", ConformanceServer.ddlResponse()),
                (c, st) -> c.prepareStatement("use database app;").execute()));
        ways.put("USE through a streamed Statement",
            new Entering("?fetch_size=100", ex(ConformanceServer.streamRequest("USE app", QUORUM), ConformanceServer.ddlResponse()),
                (c, st) -> st.execute("USE app")));
        for (Map.Entry<String, Entering> way : ways.entrySet()) {
            String name = way.getKey();
            Entering entering = way.getValue();
            boolean streams = entering.urlRest.contains("fetch_size");
            ConformanceServer.Exchange one = streams
                ? ex(ConformanceServer.streamRequest("SELECT 1", QUORUM), ConformanceServer.mutationResponse(0))
                : query("SELECT 1", ConformanceServer.mutationResponse(0));
            ConformanceServer server = ConformanceServer.sessions(List.of(
                // In app; then the server goes away while the connection sits idle.
                List.of(entering.sent, one.thenHangUp()),
                // The new session: the database first, then the statements.
                List.of(entersApp,
                    streams ? ex(ConformanceServer.streamRequest(count, QUORUM), ConformanceServer.mutationResponse(3))
                            : query(count, ConformanceServer.mutationResponse(3)),
                    streams ? ex(ConformanceServer.streamRequest(insert, QUORUM), ConformanceServer.mutationResponse(1))
                            : query(insert, ConformanceServer.mutationResponse(1)))));
            try (Connection c = DriverManager.getConnection(url(server, entering.urlRest), creds());
                 Statement st = c.createStatement()) {
                entering.how.run(c, st);
                st.execute("SELECT 1");
                assertTrue(server.awaitEnded(1, 2_000), name);
                assertTrue(ConformanceServer.awaitSeenClosed(c.unwrap(Skaidb.Connection.class), 2_000), name);
                // The next statements run in app, on the new session.
                st.execute(count);
                assertEquals(3, st.getUpdateCount(), name);
                assertEquals(1, st.executeUpdate(insert), name);
                assertEquals(1, c.unwrap(Skaidb.Connection.class).reconnects(), name);
            }
            assertNull(server.finish(), name);
            assertEquals(3, server.requests(1).size(), name + ": USE, then the two statements");
        }
    }

    @Test
    void getCatalogIsTheDatabaseAUseStatementEntered() throws Exception {
        byte[] ok = ConformanceServer.ddlResponse();
        ConformanceServer server = new ConformanceServer("ok", List.of(
            query("USE \"app\"", ok),                    // the URL's database, at connect
            query("USE reports", ok),                    // a USE through a Statement
            query("USE \"app\"", ok),                    // setCatalog, back to the URL's database
            query("use database staging -- c", ok),      // a USE through a PreparedStatement
            query("USE nowhere", ConformanceServer.errorResponse("database \"nowhere\" does not exist"))));
        try (Connection c = DriverManager.getConnection(url(server, "/app"), creds());
             Statement st = c.createStatement()) {
            assertEquals("app", c.getCatalog());
            st.execute("USE reports");
            assertEquals("reports", c.getCatalog(), "the database the connection is in, not the one it started in");
            // The connection is in reports, so going back to app is a USE to send.
            c.setCatalog("app");
            assertEquals(3, server.requests().size(), "setCatalog compared with the database of the URL");
            assertEquals("app", c.getCatalog());
            c.prepareStatement("use database staging -- c").execute();
            assertEquals("staging", c.getCatalog());
            c.setCatalog("staging");   // already there: nothing to send
            assertEquals(4, server.requests().size());
            // A USE the server refused entered nothing.
            assertThrows(SQLException.class, () -> st.execute("USE nowhere"));
            assertEquals("staging", c.getCatalog());
        }
        finish(server);

        // With no database chosen the server is asked, as before — until a USE names one.
        ConformanceServer none = new ConformanceServer("ok", List.of(
            query("SHOW DATABASES", ConformanceServer.rowsResponse(new String[] { "database", "current" },
                new Object[] { "default", "*" }, new Object[] { "app", "" })),
            query("USE app", ok)));
        try (Connection c = DriverManager.getConnection(url(none, ""), creds());
             Statement st = c.createStatement()) {
            assertEquals("default", c.getCatalog());
            st.execute("USE app");
            assertEquals("app", c.getCatalog());
        }
        finish(none);
    }

    @Test
    void withAFetchSizeAConsistencyOverrideIsStillSet() throws Exception {
        // With a fetch size every Statement is streamed — but SET CONSISTENCY a server takes
        // only as an ordinary statement, and refuses when it is sent with the stream opcode.
        byte[] ok = ConformanceServer.ddlResponse();
        ConformanceServer server = new ConformanceServer("ok", List.of(
            query("SET CONSISTENCY ALL", ok),
            ex(ConformanceServer.streamRequest("SET SCAN BUDGET ROWS 5", QUORUM), ok),
            query("SET CONSISTENCY DEFAULT", ok)));
        try (Connection c = DriverManager.getConnection(url(server, "?fetch_size=100"), creds());
             Statement st = c.createStatement()) {
            assertFalse(st.execute("SET CONSISTENCY ALL"));
            assertEquals(0, st.getUpdateCount());
            assertFalse(st.execute("SET SCAN BUDGET ROWS 5"));
            assertEquals(0, c.prepareStatement("SET CONSISTENCY DEFAULT").executeUpdate());
        }
        finish(server);
    }

    @Test
    void setCatalogIsNotHeldHostageByTheDatabaseItLeaves() throws Exception {
        String gone = "database \"app\" does not exist";
        byte[] ok = ConformanceServer.ddlResponse();
        Map<String, TransactionStep> ways = new java.util.LinkedHashMap<>();
        ways.put("setCatalog", (c, st) -> c.setCatalog("other"));
        ways.put("USE through a Statement", (c, st) -> st.execute("USE \"other\""));
        for (Map.Entry<String, TransactionStep> way : ways.entrySet()) {
            String name = way.getKey();
            ConformanceServer server = ConformanceServer.sessions(List.of(
                List.of(query("USE \"app\"", ok).thenHangUp()),
                // app was dropped meanwhile: a statement fails rather than run elsewhere ...
                List.of(query("USE \"app\"", ConformanceServer.errorResponse(gone))),
                // ... but the connection can still be moved, without reconnecting by hand.
                List.of(query("USE \"other\"", ok),
                    query("SELECT 1", ConformanceServer.rowsResponse(new String[] { "x" }, new Object[] { 1L })))));
            try (Connection c = DriverManager.getConnection(url(server, "/app"), creds());
                 Statement st = c.createStatement()) {
                assertTrue(server.awaitEnded(1, 2_000), name);
                assertTrue(ConformanceServer.awaitSeenClosed(c.unwrap(Skaidb.Connection.class), 2_000), name);
                SQLException e = assertThrows(SQLException.class, () -> st.executeQuery("SELECT 1"), name);
                assertEquals(gone, e.getMessage(), name);
                way.getValue().run(c, st);
                assertEquals("other", c.getCatalog(), name);
                assertTrue(st.executeQuery("SELECT 1").next(), name);
            }
            assertNull(server.finish(), name);
        }
    }

    @Test
    void sessionSettingsSurviveAReDial() throws Exception {
        String budget = "SET SCAN BUDGET ROWS 1";
        String all = "SET CONSISTENCY ALL";
        String scan = "SELECT id FROM notes";
        String refused = "resource limit: scan budget exceeded (2 rows examined)";
        byte[] ok = ConformanceServer.ddlResponse();
        Map<String, TransactionStep> ways = new java.util.LinkedHashMap<>();
        ways.put("a Statement", (c, st) -> {
            st.execute(budget);
            st.execute(all);
        });
        ways.put("a PreparedStatement", (c, st) -> {
            c.prepareStatement(budget).execute();
            c.prepareStatement(all).executeUpdate();
        });
        for (Map.Entry<String, TransactionStep> way : ways.entrySet()) {
            String name = way.getKey();
            ConformanceServer server = ConformanceServer.sessions(List.of(
                List.of(query("USE \"app\"", ok), query(budget, ok), query(all, ok).thenHangUp()),
                // The new session: its database, the consistency override, the scan budget — then the statement.
                List.of(query("USE \"app\"", ok), query(all, ok), query(budget, ok),
                    query(scan, ConformanceServer.errorResponse(refused)),
                    query("SET SCAN BUDGET DEFAULT", ok), query("SET CONSISTENCY DEFAULT", ok).thenHangUp()),
                // Put back to their defaults, they are not sent again.
                List.of(query("USE \"app\"", ok),
                    query(scan, ConformanceServer.rowsResponse(new String[] { "id" }, new Object[] { 1L })))));
            try (Connection c = DriverManager.getConnection(url(server, "/app"), creds());
                 Statement st = c.createStatement()) {
                way.getValue().run(c, st);
                assertTrue(server.awaitEnded(1, 2_000), name);
                assertTrue(ConformanceServer.awaitSeenClosed(c.unwrap(Skaidb.Connection.class), 2_000), name);
                // The limit the application set still holds on the new session.
                SQLException e = assertThrows(SQLException.class, () -> st.executeQuery(scan), name);
                assertEquals(refused, e.getMessage(), name);
                st.execute("SET SCAN BUDGET DEFAULT");
                st.execute("SET CONSISTENCY DEFAULT");
                assertTrue(server.awaitEnded(2, 2_000), name);
                assertTrue(ConformanceServer.awaitSeenClosed(c.unwrap(Skaidb.Connection.class), 2_000), name);
                assertTrue(st.executeQuery(scan).next(), name);
                assertEquals(2, c.unwrap(Skaidb.Connection.class).reconnects(), name);
            }
            assertNull(server.finish(), name);
        }
    }

    // ---- a pool's request boundaries (JDBC 4.3 beginRequest / endRequest) --------------------

    @Test
    void aRequestThatEndsPutsASearchWaitBack() throws Exception {
        byte[] ok = ConformanceServer.ddlResponse();
        byte[] three = ConformanceServer.rowsResponse(new String[] { "count" }, new Object[] { 3L });
        ConformanceServer server = new ConformanceServer("ok", List.of(
            // a request turns it on: its end turns it off with one statement
            query("SET SEARCH WAIT ON", ok), query("SET SEARCH WAIT DEFAULT", ok),
            // one that turns it on and off again leaves nothing to put back
            query("SET SEARCH WAIT ON", ok), query("set search wait off", ok),
            query("SELECT count(*) FROM notes", three)));
        try (Connection c = DriverManager.getConnection(url(server, ""), creds());
             Statement st = c.createStatement()) {
            c.beginRequest();
            st.execute("SET SEARCH WAIT ON");
            c.endRequest();
            assertEquals(2, server.requests().size());
            c.beginRequest();
            c.unwrap(Skaidb.Connection.class).setSearchWait(true);
            st.execute("set search wait off");
            c.endRequest();
            c.beginRequest();
            assertTrue(st.executeQuery("SELECT count(*) FROM notes").next());
            c.endRequest();
        }
        finish(server);
    }

    @Test
    void aRequestThatEndsLeavesTheSessionAsItFoundIt() throws Exception {
        String budget = "SET SCAN BUDGET ROWS 1";
        String all = "SET CONSISTENCY ALL";
        String count = "SELECT count(*) FROM notes";
        String insert = "INSERT INTO notes (id) VALUES (9)";
        byte[] ok = ConformanceServer.ddlResponse();
        byte[] three = ConformanceServer.rowsResponse(new String[] { "count" }, new Object[] { 3L });
        ConformanceServer server = new ConformanceServer("ok", List.of(
            // borrower 1 moves the session ...
            query("USE other", ok), query(budget, ok), query(all, ok),
            // ... and the end of its request puts it back: the database every connection starts in, no settings
            query("USE \"default\"", ok), query("SET SCAN BUDGET DEFAULT", ok), query("SET CONSISTENCY DEFAULT", ok),
            // borrower 2: not in other, not refused for a scan budget; it changes nothing, and nothing is sent for it
            query(count, three),
            // borrower 3 leaves a transaction open, and a streamed result set
            query("BEGIN", ok), query(insert, ConformanceServer.mutationResponse(1)),
            streamOfT(ConformanceServer.rowsEndResponse()), query("ROLLBACK", ok),
            // borrower 4 finds none of it
            query(count, three)));
        try (Connection c = DriverManager.getConnection(url(server, ""), creds());
             Statement st = c.createStatement()) {
            c.beginRequest();
            st.execute("USE other");
            st.execute(budget);
            st.execute(all);
            c.endRequest();
            assertEquals(6, server.requests().size(), "put back when the request ends");

            c.beginRequest();
            c.beginRequest();   // not nested: the first one counts
            assertTrue(st.executeQuery(count).next());
            c.endRequest();
            c.endRequest();     // no request is open: nothing to do
            assertEquals(7, server.requests().size());

            c.beginRequest();
            c.setAutoCommit(false);
            assertEquals(1, st.executeUpdate(insert));
            Statement reader = c.createStatement();
            reader.setFetchSize(100);
            ResultSet open = reader.executeQuery("SELECT id FROM t");
            assertTrue(open.next());
            c.endRequest();
            assertTrue(open.isClosed());
            assertEquals(11, server.requests().size(), "the transaction is rolled back, not left for the next borrower");
            c.setAutoCommit(true);

            c.beginRequest();
            assertTrue(st.executeQuery(count).next());
            c.endRequest();
            assertEquals(0, c.unwrap(Skaidb.Connection.class).reconnects());
        }
        finish(server);
    }

    @Test
    void theSessionARequestIsPutBackToIsTheOneItStartedIn() throws Exception {
        byte[] ok = ConformanceServer.ddlResponse();
        ConformanceServer server = new ConformanceServer("ok", List.of(
            // What a pool's connection-init statement set up is the pool's session: it is kept.
            query("USE \"app\"", ok), query("SET SCAN BUDGET ROWS 5000", ok),
            query("USE \"reports\"", ok), query("SET SCAN BUDGET ROWS 1", ok),
            query("USE \"app\"", ok), query("SET SCAN BUDGET ROWS 5000", ok)));
        try (Connection c = DriverManager.getConnection(url(server, "/app"), creds());
             Statement st = c.createStatement()) {
            st.execute("SET SCAN BUDGET ROWS 5000");
            c.beginRequest();
            c.setCatalog("reports");
            st.execute("SET SCAN BUDGET ROWS 1");
            c.endRequest();
            assertEquals("app", c.getCatalog());
        }
        finish(server);
    }

    @Test
    void aSessionThatCannotBePutBackCostsTheConnection() throws Exception {
        // An older server does not know SET CONSISTENCY DEFAULT.
        ConformanceServer server = new ConformanceServer("ok", List.of(
            query("SET CONSISTENCY ALL", ConformanceServer.ddlResponse()),
            query("SET CONSISTENCY DEFAULT", ConformanceServer.errorResponse("parse error: SET CONSISTENCY takes ONE, QUORUM or ALL"))));
        Connection c = DriverManager.getConnection(url(server, ""), creds());
        c.beginRequest();
        c.createStatement().execute("SET CONSISTENCY ALL");
        c.endRequest();
        // In nobody's session now: the pool must not hand it to anyone, and cannot.
        assertTrue(c.isClosed());
        assertFalse(c.isValid(1));
        assertTrue(server.awaitEnded(1, 2_000), "the socket stayed open");
        finish(server);
    }

    // ---- the statements a connection holds on the server --------------------------------

    @Test
    void anyNumberOfPreparedStatementsNeverFillsTheServersTable() throws Exception {
        // 300 PreparedStatements, each with a text of its own, executed and
        // dropped; a server holds at most 256 prepared statements for a connection.
        Instant at = Instant.parse("2026-11-16T10:20:30.123Z");
        List<ConformanceServer.Exchange> script = new ArrayList<>();
        for (int n = 0; n < 300; n++) {
            script.add(ex(ConformanceServer.prepareRequest("INSERT INTO t (id, a" + n + ") VALUES (?, ?)"),
                ConformanceServer.preparedResponse(n + 1, 2)));
            script.add(ex(ConformanceServer.executeRequest(n + 1, QUORUM, (long) n, at), ConformanceServer.mutationResponse(1)));
        }
        // A text used a moment ago still has its statement; one let go long ago is prepared again.
        script.add(ex(ConformanceServer.executeRequest(300, QUORUM, 299L, at), ConformanceServer.mutationResponse(1)));
        script.add(ex(ConformanceServer.prepareRequest("INSERT INTO t (id, a0) VALUES (?, ?)"),
            ConformanceServer.preparedResponse(301, 2)));
        script.add(ex(ConformanceServer.executeRequest(301, QUORUM, 0L, at), ConformanceServer.mutationResponse(1)));
        ConformanceServer server = new ConformanceServer("ok", script);
        try (Connection c = DriverManager.getConnection(url(server, ""), creds())) {
            for (int n = 0; n < 300; n++) {
                PreparedStatement ps = c.prepareStatement("INSERT INTO t (id, a" + n + ") VALUES (?, ?)");
                ps.setLong(1, n);
                ps.setTimestamp(2, Timestamp.from(at));   // typed every time: never a literal in the text
                assertEquals(1, ps.executeUpdate(), "statement " + (n + 1));
                // Closed or simply dropped, it is the same: the statement on
                // the server belongs to the connection, which keeps it for
                // the next PreparedStatement with this text.
                if (n % 2 == 0) ps.close();
            }
            for (int n : new int[] { 299, 0 }) {
                try (PreparedStatement ps = c.prepareStatement("INSERT INTO t (id, a" + n + ") VALUES (?, ?)")) {
                    ps.setLong(1, n);
                    ps.setTimestamp(2, Timestamp.from(at));
                    assertEquals(1, ps.executeUpdate());
                }
            }
        }
        finish(server);
        // The connection kept the 240 used last and gave the server back the
        // slot of each one it let go, the least recently used first — so the
        // server never held more than 240.
        List<Integer> freed = new ArrayList<>();
        for (int id = 1; id <= 61; id++) freed.add(id);
        assertEquals(freed, server.closes());
    }

    @Test
    void aPreparedStatementHeldAcrossAReDialRunsAsItself() throws Exception {
        // The same parameters, a different effect.
        String update = "UPDATE t SET v = ? WHERE id = ?";
        String delete = "DELETE FROM t WHERE v = ? AND id = ?";
        ConformanceServer server = ConformanceServer.sessions(List.of(
            List.of(ex(ConformanceServer.prepareRequest(update), ConformanceServer.preparedResponse(1, 2)),
                ex(ConformanceServer.executeRequest(1, QUORUM, "u", 1L), ConformanceServer.mutationResponse(1)),
                ex(ConformanceServer.prepareRequest(delete), ConformanceServer.preparedResponse(2, 2)),
                ex(ConformanceServer.executeRequest(2, QUORUM, "d", 2L), ConformanceServer.mutationResponse(1)),
                query("SELECT 1", ConformanceServer.mutationResponse(0)).thenHangUp()),
            // On the new connection the DELETE comes first and takes the id the UPDATE had on the old one.
            List.of(ex(ConformanceServer.prepareRequest(delete), ConformanceServer.preparedResponse(1, 2)),
                ex(ConformanceServer.executeRequest(1, QUORUM, "d", 2L), ConformanceServer.mutationResponse(1)),
                ex(ConformanceServer.prepareRequest(update), ConformanceServer.preparedResponse(2, 2)),
                ex(ConformanceServer.executeRequest(2, QUORUM, "u", 1L), ConformanceServer.mutationResponse(1)),
                ex(ConformanceServer.batchRequest(2, QUORUM, new Object[] { "v", 3L }), ConformanceServer.mutationResponse(1)))));
        try (Connection c = DriverManager.getConnection(url(server, ""), creds());
             PreparedStatement up = c.prepareStatement(update);
             PreparedStatement del = c.prepareStatement(delete);
             Statement st = c.createStatement()) {
            up.setString(1, "u");
            up.setLong(2, 1);
            del.setString(1, "d");
            del.setLong(2, 2);
            assertEquals(1, up.executeUpdate());
            assertEquals(1, del.executeUpdate());

            st.execute("SELECT 1");
            assertTrue(server.awaitEnded(1, 2_000));
            assertTrue(ConformanceServer.awaitSeenClosed(c.unwrap(Skaidb.Connection.class), 2_000));

            // The PreparedStatements made before the loss, the DELETE first.
            assertEquals(1, del.executeUpdate());
            assertEquals(1, up.executeUpdate(), "the UPDATE ran as the UPDATE");
            up.setString(1, "v");
            up.setLong(2, 3);
            up.addBatch();
            assertEquals(1, up.executeBatch().length);
        }
        // Byte for byte as scripted: nothing was executed under an id of the old connection.
        finish(server);
    }

    @Test
    void dataSourceForPools() throws Exception {
        ConformanceServer server = new ConformanceServer("ok", List.of(
            query("USE \"app\"", ConformanceServer.ddlResponse()),
            query("SELECT 1", ConformanceServer.rowsResponse(new String[] { "x" }, new Object[] { 1L }))));
        SkaidbDataSource ds = new SkaidbDataSource();
        ds.setUrl(url(server, "/app"));
        ds.setUser(ConformanceServer.username());
        ds.setPassword(ConformanceServer.password());
        try (Connection c = ds.getConnection()) {
            assertTrue(c.isValid(5), "isValid is a SELECT 1 round trip");
            assertEquals("app", c.getCatalog());
            assertTrue(c.isWrapperFor(Skaidb.Connection.class));
            assertTrue(c.unwrap(Skaidb.Connection.class).isUsable());
        }
        assertTrue(!new SkaidbDataSource().isWrapperFor(Connection.class));
        assertThrows(SQLException.class, () -> new SkaidbDataSource().getConnection());
        finish(server);
    }

    @Test
    void databaseMetaData() throws Exception {
        byte[] tables = ConformanceServer.rowsResponse(
            new String[] { "table", "primary_key", "replication", "nodes", "witness", "transition", "kind" },
            new Object[] { "people", "org, id", null, null, true, false, "row" },
            new Object[] { "events", "id", null, null, true, false, "timeseries" },
            new Object[] { "v_people", "", null, null, false, false, "view" });
        byte[] describe = ConformanceServer.rowsResponse(new String[] { "column", "key", "indexes" },
            new Object[] { "org", "primary key (1/2)", "" },
            new Object[] { "id", "primary key (2/2)", "" },
            new Object[] { "email", "", "people_email (secondary)" });
        ConformanceServer server = new ConformanceServer("ok", List.of(
            query("USE \"app\"", ConformanceServer.ddlResponse()),
            query("SHOW TABLES", tables),
            query("SHOW TABLES", tables),
            query("DESCRIBE \"people\"", describe),
            query("SHOW TABLES", tables),
            query("DESCRIBE \"people\"", describe),
            query("SHOW DATABASES", ConformanceServer.rowsResponse(new String[] { "database", "current" },
                new Object[] { "default", "" }, new Object[] { "app", "*" }))));
        try (Connection c = DriverManager.getConnection(url(server, "/app"), creds())) {
            DatabaseMetaData md = c.getMetaData();
            assertEquals("skaidb", md.getDatabaseProductName());
            assertEquals(Skaidb.VERSION, md.getDriverVersion());
            assertEquals("\"", md.getIdentifierQuoteString());

            List<String> names = new ArrayList<>();
            try (ResultSet rs = md.getTables(null, null, "%e%", new String[] { "TABLE", "TIMESERIES" })) {
                while (rs.next()) {
                    assertEquals("app", rs.getString("TABLE_CAT"));
                    names.add(rs.getString("TABLE_NAME") + ":" + rs.getString("TABLE_TYPE"));
                }
            }
            assertEquals(List.of("people:TABLE", "events:TIMESERIES"), names);
            assertFalse(md.getTables("other", null, null, null).next(), "other catalogs answer empty");

            List<String> cols = new ArrayList<>();
            try (ResultSet rs = md.getColumns(null, null, "people", null)) {
                while (rs.next()) cols.add(rs.getString("COLUMN_NAME") + ":" + rs.getInt("DATA_TYPE") + ":" + rs.getString("IS_NULLABLE"));
            }
            assertEquals(List.of("org:1111:NO", "id:1111:NO", "email:1111:"), cols);

            List<String> pk = new ArrayList<>();
            try (ResultSet rs = md.getPrimaryKeys(null, null, "people")) {
                while (rs.next()) pk.add(rs.getShort("KEY_SEQ") + "=" + rs.getString("COLUMN_NAME"));
            }
            assertEquals(List.of("1=org", "2=id"), pk);

            List<String> cats = new ArrayList<>();
            try (ResultSet rs = md.getCatalogs()) { while (rs.next()) cats.add(rs.getString(1)); }
            assertEquals(List.of("app", "default"), cats);

            assertFalse(md.getSchemas().next());
            assertFalse(md.getProcedures(null, null, "%").next());
            assertEquals(4, md.getImportedKeys(null, null, "people").findColumn("PKCOLUMN_NAME"));
            assertTrue(md.getTypeInfo().next());
        }
        finish(server);
    }

    // ---- values and unsupported features ----------------------------------------------------

    @Test
    void resultSetConversions() throws SQLException {
        UUID u = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
        Instant t = Instant.ofEpochMilli(1_700_000_000_123L);
        List<Object[]> rows = new ArrayList<>();
        rows.add(new Object[] { 5_000_000_000L, "42", new BigDecimal("12.50"), u.toString(), t,
            List.of(1L, "a"), new java.util.LinkedHashMap<>(Map.of("k", 1L)), 2.75, true, null });
        SkaidbResultSet rs = new SkaidbResultSet(null,
            new String[] { "big", "num", "dec", "uid", "ts", "arr", "doc", "dbl", "flag", "nothing" }, rows);
        assertThrows(SQLException.class, () -> rs.getInt(1), "no current row yet");
        assertTrue(rs.next());
        assertEquals("22003", assertThrows(SQLDataException.class, () -> rs.getInt(1)).getSQLState());
        assertEquals(5_000_000_000L, rs.getLong(1));
        assertEquals(42, rs.getInt("num"), "numeric text converts");
        assertEquals(new BigDecimal("12.50"), rs.getBigDecimal("dec"));
        assertEquals(12, rs.getInt("dec"));
        assertEquals("12.50", rs.getString("dec"));
        assertEquals(u, rs.getObject("uid", UUID.class), "a UUID parses from text");
        assertEquals(Timestamp.from(t), rs.getObject("ts"), "getObject: JDBC's Timestamp");
        assertEquals(t, rs.getObject("ts", Instant.class));
        assertEquals(LocalDateTime.of(2023, 11, 14, 22, 13, 20, 123_000_000), rs.getObject("ts", LocalDateTime.class));
        assertEquals(t.atOffset(java.time.ZoneOffset.UTC), rs.getObject("ts", OffsetDateTime.class));
        assertArrayEquals(new Object[] { 1L, "a" }, (Object[]) rs.getArray("arr").getArray());
        assertEquals(List.of(1L, "a"), rs.getObject("arr", List.class));
        assertEquals("[1,\"a\"]", rs.getString("arr"));
        assertEquals("{\"k\":1}", rs.getString("doc"));
        assertEquals(Map.of("k", 1L), rs.getObject("doc", Map.class));
        assertEquals(2.75f, rs.getFloat("dbl"));
        assertEquals(2, rs.getInt("dbl"));
        assertTrue(rs.getBoolean("flag"));
        assertEquals(1, rs.getInt("flag"));
        assertEquals(0, rs.getInt("nothing"));
        assertTrue(rs.wasNull());
        assertNull(rs.getObject("nothing", Long.class));
        assertThrows(SQLDataException.class, () -> rs.getObject("nothing", long.class));
        assertThrows(SQLDataException.class, () -> rs.getInt("uid"));
        assertEquals("42703", assertThrows(SQLException.class, () -> rs.findColumn("nope")).getSQLState());
        assertThrows(SQLFeatureNotSupportedException.class, rs::previous);
        assertThrows(SQLFeatureNotSupportedException.class, () -> rs.updateInt(1, 1));
        assertTrue(rs.isFirst() && rs.isLast());
        ResultSetMetaData md = rs.getMetaData();
        assertEquals(Types.DECIMAL, md.getColumnType(3));
        assertEquals(2, md.getScale(3));
        assertEquals(Types.TIMESTAMP, md.getColumnType(5));
        assertEquals(Types.ARRAY, md.getColumnType(6));
        assertEquals("DOCUMENT", md.getColumnTypeName(7));
        assertEquals(Types.OTHER, md.getColumnType(10), "no value to infer from");
        assertFalse(rs.next());
        assertTrue(rs.isAfterLast());
        rs.close();
        assertThrows(SQLException.class, rs::next);
    }

    @Test
    void bindConversions() throws SQLException {
        assertEquals(7L, Values.toBind(7));
        assertEquals(1.5, Values.toBind(1.5f));
        assertEquals(Instant.ofEpochMilli(1000), Values.toBind(new Timestamp(1000)));
        assertEquals(Instant.parse("2024-01-02T03:04:05Z"), Values.toBind(LocalDateTime.of(2024, 1, 2, 3, 4, 5)));
        assertEquals(Instant.parse("2024-01-02T00:00:00Z"), Values.toBind(java.time.LocalDate.of(2024, 1, 2)));
        assertEquals(List.of(1L, "x"), Values.toBind(new Object[] { 1, 'x' }));
        assertEquals(new BigDecimal("12345678901234567890"), Values.toBind(new java.math.BigInteger("12345678901234567890")));
        assertEquals(List.of(2L), Values.toBind(new SkaidbArray(List.of(2L))));
        assertEquals("12", Values.toBind(12, Types.VARCHAR));
        assertEquals(12L, Values.toBind("12", Types.BIGINT));
        assertEquals(true, Values.toBind("yes", Types.BOOLEAN));
        assertThrows(SQLDataException.class, () -> Values.toBind(new Object() { }));
        assertThrows(SQLDataException.class, () -> Values.toBind(java.sql.Time.valueOf("10:00:00")));
    }

    @Test
    void unsupportedFeaturesSaySo() throws Exception {
        ConformanceServer server = new ConformanceServer("ok", List.of());
        try (Connection c = DriverManager.getConnection(url(server, ""), creds())) {
            assertThrows(SQLFeatureNotSupportedException.class,
                () -> c.createStatement(ResultSet.TYPE_SCROLL_INSENSITIVE, ResultSet.CONCUR_READ_ONLY));
            assertThrows(SQLFeatureNotSupportedException.class,
                () -> c.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_UPDATABLE));
            assertThrows(SQLFeatureNotSupportedException.class, () -> c.prepareCall("CALL p()"));
            assertThrows(SQLFeatureNotSupportedException.class,
                () -> c.prepareStatement("INSERT INTO t (id) VALUES (1)", Statement.RETURN_GENERATED_KEYS));
            assertThrows(SQLFeatureNotSupportedException.class, () -> c.setTransactionIsolation(Connection.TRANSACTION_SERIALIZABLE));
            assertThrows(SQLFeatureNotSupportedException.class, c::createBlob);
            Statement st = c.createStatement();
            assertThrows(SQLFeatureNotSupportedException.class, st::cancel);
            assertFalse(st.getGeneratedKeys().next());
            st.close();
            assertThrows(SQLException.class, () -> st.executeQuery("SELECT 1"));
        }
        finish(server);
    }

    @Test
    void closedConnectionRefusesWork() throws Exception {
        ConformanceServer server = new ConformanceServer("ok", List.of());
        Connection c = DriverManager.getConnection(url(server, ""), creds());
        Statement st = c.createStatement();
        c.close();
        assertTrue(c.isClosed());
        assertFalse(c.isValid(1));
        assertEquals("08003", assertThrows(SQLException.class, c::createStatement).getSQLState());
        assertEquals("08003", assertThrows(SQLException.class, () -> st.executeQuery("SELECT 1")).getSQLState());
        finish(server);
    }
}
