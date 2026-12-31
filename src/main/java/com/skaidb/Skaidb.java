package com.skaidb;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.security.MessageDigest;

/**
 * Official skaidb driver for Java. The API is modeled on JDBC — {@code connect},
 * {@code prepare}, {@code setInt}/{@code setString}, {@code executeQuery}/
 * {@code executeUpdate}, and a {@code ResultSet} with {@code next()}/{@code getX}
 * — so a JDBC user has essentially nothing new to learn. Pure JDK: no
 * third-party dependencies.
 *
 * <pre>{@code
 * try (Skaidb.Connection conn = Skaidb.connect("skaidb://user:pass@localhost:7000")) {
 *     conn.execute("CREATE TABLE users (PRIMARY KEY (id))");
 *     try (Skaidb.Query q = conn.prepare("INSERT INTO users (id, name) VALUES (?, ?)")) {
 *         q.setInt(1, 1).setString(2, "Ada").executeUpdate();
 *     }
 *     Skaidb.ResultSet rs = conn.prepare("SELECT id, name FROM users WHERE id = ?")
 *                               .setInt(1, 1).executeQuery();
 *     while (rs.next()) System.out.println(rs.getInt("id") + " " + rs.getString("name"));
 * }
 * }</pre>
 */
public final class Skaidb {

    private Skaidb() {}

    /**
     * The driver's own version, as reported to the server in the Hello frame
     * (the {@code drivers} table's client_version). Derived from the package
     * metadata so it always equals the published artifact version: the jar
     * manifest's Implementation-Version first, then the build-time
     * {@code version.properties} resource, and only then the literal below.
     */
    public static final String VERSION = detectVersion();

    private static final String FALLBACK_VERSION = "1.7.0";

    private static String detectVersion() {
        try {
            Package pkg = Skaidb.class.getPackage();
            String v = pkg == null ? null : pkg.getImplementationVersion();
            if (v != null && !v.isEmpty()) return v;
            try (java.io.InputStream in = Skaidb.class.getResourceAsStream("version.properties")) {
                if (in != null) {
                    java.util.Properties props = new java.util.Properties();
                    props.load(in);
                    v = props.getProperty("version");
                    if (v != null && !v.isEmpty() && !v.startsWith("$")) return v;
                }
            }
        } catch (IOException | RuntimeException e) {
            // fall through: a build without metadata still identifies itself
        }
        return FALLBACK_VERSION;
    }

    /** {@link #VERSION}, as a method for callers that prefer one. */
    public static String version() { return VERSION; }

    public static final int CONSISTENCY_ONE = 0;
    public static final int CONSISTENCY_QUORUM = 1;
    public static final int CONSISTENCY_ALL = 2;

    /**
     * Connect using a {@code skaidb://user:pass@host:port/db?consistency=quorum}
     * URL. See {@link #parseDsn} for every accepted component.
     */
    public static Connection connect(String dsn) {
        return new Connection(parseDsn(dsn));
    }

    /** Connect with explicit {@link ConnectOptions} (no URL quoting involved). */
    public static Connection connect(ConnectOptions options) {
        return new Connection(options.copy().validate());
    }

    /** Authenticate with SCRAM-SHA-256 (user name + password). The default. */
    public static final String AUTH_SCRAM = "scram";
    /**
     * Authenticate with the TLS client certificate (wire mechanism EXTERNAL):
     * the certificate's Common Name is the user, no password is sent.
     */
    public static final String AUTH_CERTIFICATE = "certificate";

    /**
     * Everything a connection needs, as a mutable builder. {@link #parseDsn}
     * produces one from a URL; {@link Skaidb#connect(ConnectOptions)} dials it.
     * Values are taken verbatim, so passwords need no URL escaping here.
     *
     * <pre>{@code
     * Skaidb.connect(new Skaidb.ConnectOptions()
     *         .host("db1", 7000).host("db2", 7000)
     *         .user("app").password("s3cret").database("orders")
     *         .tlsCa("/etc/skaidb/ca.pem"));
     * }</pre>
     */
    public static final class ConnectOptions {
        List<String> seeds = new ArrayList<>();
        /** Null = not given: "anonymous" for SCRAM, empty for certificate login. */
        String user;
        String password = "";
        String database = "";
        int consistency = CONSISTENCY_QUORUM;
        boolean tls = false;
        String tlsCa = "";
        boolean tlsInsecure = false;
        String tlsServerName = "skaidb";
        String tlsClientCert = "";
        String tlsClientKey = "";
        String authMechanism = AUTH_SCRAM;

        public ConnectOptions() {}

        /** Add a seed endpoint. Seeds are dialled in shuffled order until one authenticates. */
        public ConnectOptions host(String host, int port) {
            if (host == null || host.isEmpty()) throw new SkaidbException("empty host");
            seeds.add(host + ":" + port);
            return this;
        }
        /** Add a seed as {@code host} or {@code host:port} (port 7000 when omitted). */
        public ConnectOptions host(String hostPort) {
            String h = hostPort == null ? "" : hostPort.trim();
            if (h.isEmpty()) throw new SkaidbException("empty host");
            seeds.add(hasPort(h) ? h : h + ":7000");
            return this;
        }
        public ConnectOptions user(String user) { this.user = user; return this; }
        public ConnectOptions password(String password) { this.password = password == null ? "" : password; return this; }
        /**
         * Session database, entered with {@code USE} after every connect —
         * and after a reconnect, unless a {@code USE} statement has entered
         * another one since: then that one is.
         */
        public ConnectOptions database(String database) { this.database = database == null ? "" : database; return this; }
        /** Default consistency: {@link #CONSISTENCY_ONE}, {@link #CONSISTENCY_QUORUM} or {@link #CONSISTENCY_ALL}. */
        public ConnectOptions consistency(int level) {
            if (level < 0 || level > 2) throw new SkaidbException("bad consistency " + level);
            this.consistency = level;
            return this;
        }
        /** {@code one}, {@code quorum} or {@code all}. */
        public ConnectOptions consistency(String level) { this.consistency = parseConsistency(level); return this; }
        /** Encrypt with TLS, verifying the server against the JVM trust store (or {@link #tlsCa}). */
        public ConnectOptions tls(boolean tls) { this.tls = tls; return this; }
        /** Trust only the CA certificate(s) in this PEM file. Implies TLS. */
        public ConnectOptions tlsCa(String pemPath) { this.tlsCa = pemPath == null ? "" : pemPath; return this; }
        /** Encrypt but verify nothing. Development only. Implies TLS. */
        public ConnectOptions tlsInsecure(boolean insecure) { this.tlsInsecure = insecure; return this; }
        /** SNI name and the name the server certificate must carry (default {@code skaidb}). */
        public ConnectOptions tlsServerName(String name) { this.tlsServerName = name; return this; }
        /**
         * Present this client certificate (PEM, leaf first, optionally followed
         * by its chain) in the TLS handshake. Implies TLS; needs {@link #tlsClientKey}.
         */
        public ConnectOptions tlsClientCert(String pemPath) { this.tlsClientCert = pemPath == null ? "" : pemPath; return this; }
        /**
         * The client certificate's private key: an unencrypted PEM file,
         * PKCS#8 ({@code BEGIN PRIVATE KEY}, RSA / EC / Ed25519) or PKCS#1
         * ({@code BEGIN RSA PRIVATE KEY}).
         */
        public ConnectOptions tlsClientKey(String pemPath) { this.tlsClientKey = pemPath == null ? "" : pemPath; return this; }
        /** {@link #AUTH_SCRAM} (default) or {@link #AUTH_CERTIFICATE}. */
        public ConnectOptions authMechanism(String mechanism) {
            String m = mechanism == null ? "" : mechanism.toLowerCase(java.util.Locale.ROOT);
            if (m.isEmpty()) m = AUTH_SCRAM;
            if (!m.equals(AUTH_SCRAM) && !m.equals(AUTH_CERTIFICATE))
                throw new SkaidbException("unknown auth_mechanism " + mechanism + " (use scram or certificate)");
            this.authMechanism = m;
            return this;
        }

        ConnectOptions copy() {
            ConnectOptions c = new ConnectOptions();
            c.seeds = new ArrayList<>(seeds);
            c.user = user; c.password = password; c.database = database;
            c.consistency = consistency; c.tls = tls; c.tlsCa = tlsCa;
            c.tlsInsecure = tlsInsecure; c.tlsServerName = tlsServerName;
            c.tlsClientCert = tlsClientCert; c.tlsClientKey = tlsClientKey;
            c.authMechanism = authMechanism;
            return c;
        }

        /** Derive the implied settings and refuse contradictory ones. */
        ConnectOptions validate() {
            if (seeds.isEmpty()) throw new SkaidbException("no host given");
            if (tlsServerName == null || tlsServerName.isEmpty()) tlsServerName = "skaidb";
            if (tlsClientCert.isEmpty() != tlsClientKey.isEmpty())
                throw new SkaidbException("tls_client_cert and tls_client_key go together");
            tls = tls || !tlsCa.isEmpty() || tlsInsecure || !tlsClientCert.isEmpty();
            if (authMechanism.equals(AUTH_CERTIFICATE) && tlsClientCert.isEmpty())
                throw new SkaidbException(
                    "certificate authentication needs TLS with a client certificate "
                    + "(tls_client_cert and tls_client_key)");
            if (user == null) user = authMechanism.equals(AUTH_CERTIFICATE) ? "" : "anonymous";
            return this;
        }
    }

    private static boolean hasPort(String h) {
        // [v6]:port, host:port; a bare IPv6 literal has several colons
        if (h.startsWith("[")) return h.contains("]:");
        return h.indexOf(':') >= 0 && h.indexOf(':') == h.lastIndexOf(':');
    }

    /**
     * Decode a DSN without dialling. {@code skaidb://[user[:pass]@]host[:port][,host2[:port]...][/db][?options]}
     * with options {@code consistency=one|quorum|all}, {@code tls=true},
     * {@code tls_ca=/path/ca.pem}, {@code tls_insecure=true},
     * {@code tls_server_name=name}, {@code tls_client_cert=/path/client.pem},
     * {@code tls_client_key=/path/client.key},
     * {@code auth_mechanism=scram|certificate}.
     */
    static ConnectOptions parseDsn(String dsn) {
        try {
            URI u = URI.create(dsn);
            if (!"skaidb".equals(u.getScheme()))
                throw new SkaidbException("DSN scheme must be skaidb://");
            // A comma-separated seed list is not a legal URI host, so
            // java.net.URI cannot decompose the authority — getUserInfo() and
            // getHost() both come back null and credentials would silently
            // degrade to anonymous. Parse the authority ourselves.
            String authority = u.getAuthority() != null ? u.getAuthority() : u.getSchemeSpecificPart();
            authority = authority.replaceFirst("^//", "");
            int slash = authority.indexOf('/');
            if (slash >= 0) authority = authority.substring(0, slash);
            ConnectOptions o = new ConnectOptions();
            int at = authority.lastIndexOf('@');
            if (at >= 0) {
                String ui = authority.substring(0, at);
                authority = authority.substring(at + 1);
                String[] up = ui.split(":", 2);
                o.user = up[0];
                if (up.length > 1) o.password = up[1];
            }
            // Session database from the URL path: skaidb://host:7000/app
            o.database = u.getPath() == null ? "" : u.getPath().replaceFirst("^/", "");
            String q = u.getQuery();
            if (q != null) {
                for (String part : q.split("&")) {
                    if (part.startsWith("consistency=")) {
                        o.consistency = parseConsistency(part.substring("consistency=".length()));
                    } else if (part.startsWith("tls_ca=")) {
                        o.tlsCa = part.substring("tls_ca=".length());
                    } else if (part.startsWith("tls_server_name=")) {
                        o.tlsServerName = part.substring("tls_server_name=".length());
                    } else if (part.startsWith("tls_client_cert=")) {
                        o.tlsClientCert = part.substring("tls_client_cert=".length());
                    } else if (part.startsWith("tls_client_key=")) {
                        o.tlsClientKey = part.substring("tls_client_key=".length());
                    } else if (part.startsWith("auth_mechanism=")) {
                        o.authMechanism(part.substring("auth_mechanism=".length()));
                    } else if (part.equals("tls_insecure=true") || part.equals("tls_insecure=1")) {
                        o.tlsInsecure = true;
                    } else if (part.equals("tls=true") || part.equals("tls=1")) {
                        o.tls = true;
                    }
                }
            }
            // Seeds: skaidb://user:pass@h1:7000,h2:7000,h3/db
            for (String h : authority.split(",")) {
                h = h.trim();
                if (h.isEmpty()) continue;
                o.seeds.add(h.contains(":") ? h : h + ":7000");
            }
            if (o.seeds.isEmpty()) throw new SkaidbException("DSN has no host");
            return o.validate();
        } catch (IllegalArgumentException e) {
            throw new SkaidbException("bad DSN: " + e.getMessage());
        }
    }

    /** Connect to one host explicitly: QUORUM consistency, no TLS, no session database. */
    public static Connection connect(String host, int port, String user, String password) {
        return connect(new ConnectOptions().host(host, port).user(user).password(password));
    }

    static int parseConsistency(String s) {
        switch (s.toLowerCase(java.util.Locale.ROOT)) {
            case "one": return CONSISTENCY_ONE;
            case "all": return CONSISTENCY_ALL;
            case "":
            case "quorum": return CONSISTENCY_QUORUM;
            default: throw new SkaidbException("bad consistency " + s);
        }
    }

    /**
     * Thrown on connection, protocol, or statement errors. One statement
     * error has a type of its own: {@link TransactionConflictException}.
     */
    public static class SkaidbException extends RuntimeException {
        private static final long serialVersionUID = 1L;
        public SkaidbException(String message) { super(message); }

        /** Classifies a server reply. A code alone never authorizes replaying a write. */
        public String serverCode() {
            String msg = getMessage();
            if (msg == null) return null;
            if (msg.startsWith("batch row ") && msg.endsWith(" rows applied before it)")) {
                if (!msg.endsWith(" (0 rows applied before it)")) return "partial_write";
                msg = msg.substring(msg.indexOf(": ") + 2);
            }
            if (msg.contains("; rows of this statement that were written before that and stay: ") ||
                msg.contains("statement had already written part of its rows")) return "partial_write";
            if (msg.startsWith("cluster error: ")) msg = msg.substring("cluster error: ".length());
            if (msg.startsWith("CAS outcome unknown:") ||
                msg.startsWith("COMMIT outcome unknown:") ||
                msg.startsWith("write outcome unknown:") ||
                msg.startsWith("write quorum not met: 0/")) return "outcome_unknown";
            if (msg.startsWith("CAS partial outcome:")) return "partial_write";
            if (msg.startsWith("write quorum not met:")) return "under_replicated";
            if (msg.startsWith("CAS applied;") || msg.startsWith("search wait not met: the write is applied")) return "applied";
            if (msg.contains("not applied; safe to retry")
                    || (msg.startsWith("COMMIT ") && msg.contains("nothing was applied"))) return "not_applied";
            if (msg.startsWith("read quorum not met:") ||
                msg.startsWith("search incomplete:") ||
                msg.startsWith("the members do not have the same rows for this search yet")) return "read_quorum";
            if (msg.startsWith("the search index is behind")) return "search_index_behind";
            if (msg.startsWith("resource limit: scan budget exceeded") ||
                msg.startsWith("scan budget exceeded")) return "scan_budget";
            if (msg.startsWith("unique violation:")) return "duplicate_key";
            if (msg.startsWith("check violation:")) return "check_violation";
            if (msg.startsWith("unsupported: search index '") &&
                msg.endsWith("' is not served yet: this member is confirming at start-up whether it is resyncing — retry shortly")) return "not_ready";
            if (msg.startsWith("resyncing:") ||
                msg.startsWith("not ready:")) return "not_ready";
            if (msg.startsWith("transaction conflict:")) return "transaction_conflict";
            return null;
        }
        public SkaidbException(String message, Throwable cause) { super(message, cause); }
    }

    /**
     * The server refused a {@code COMMIT} because another writer changed a
     * row the transaction writes after the transaction began: the statement
     * error whose message starts with {@code transaction conflict:}. The
     * message is the server's, unchanged.
     *
     * <p>Nothing was committed, the transaction is over and the connection
     * is back in autocommit and usable, so running the whole transaction
     * again from {@code BEGIN} is safe — which is what {@link
     * Connection#transaction(TransactionBody)} does. It is a statement error
     * like any other: {@code catch (SkaidbException e)} still catches it,
     * the connection is not re-dialled, and it does not count against a
     * {@link Pool} member's health.
     */
    public static final class TransactionConflictException extends SkaidbException {
        private static final long serialVersionUID = 1L;
        public TransactionConflictException(String message) { super(message); }
    }

    /**
     * What a transaction conflict's message starts with (PROTOCOL.md §6
     * rule 6). Only the prefix is matched: the rest of the text may change.
     */
    static final String CONFLICT_PREFIX = "transaction conflict:";

    /**
     * What the refusal of a prepare starts with when the connection's
     * prepared-statement table on the server is full (PROTOCOL.md §3.3).
     */
    static final String TOO_MANY_PREPARED = "too many prepared statements";

    /**
     * What a transport error says when the socket ended where the server's
     * next frame was due: the server closed the connection.
     */
    static final String CLOSED_BY_SERVER = "the connection was closed by the server";

    /**
     * What a transport failure says: its message — or, where the JDK gives
     * it none, what it stands for, so that no error reads "query failed:
     * null".
     */
    static String reason(Throwable e) {
        String m = e.getMessage();
        if (m != null && !m.isEmpty()) return m;
        if (e instanceof java.nio.channels.ClosedByInterruptException)
            return "the thread was interrupted while it waited for the server, and the connection was closed";
        if (e instanceof java.net.SocketTimeoutException) return "Read timed out";
        if (e instanceof java.nio.channels.ClosedChannelException) return "the connection was closed";
        if (e instanceof EOFException) return CLOSED_BY_SERVER;
        return e.getClass().getSimpleName();
    }

    /**
     * What every error for a statement of a transaction starts with once
     * the transaction's connection is gone: the statement was not sent.
     */
    static final String LOST_IN_TRANSACTION = "the connection was lost during the transaction";

    /**
     * The exception for a server {@code Error} response: the server's
     * message, unchanged, as a {@link TransactionConflictException} when it
     * is a transaction conflict.
     */
    static SkaidbException serverError(String message) {
        return message.startsWith(CONFLICT_PREFIX)
            ? new TransactionConflictException(message) : new SkaidbException(message);
    }

    /**
     * The statements of one transaction, for {@link
     * Connection#transaction(TransactionBody, int, String)} and {@link
     * Pool#transaction(TransactionBody, int, String)}.
     *
     * <p>Run every statement on {@code conn}, the one connection the
     * transaction is open on, and return the transaction's result ({@code
     * null} when it has none). Throwing rolls the transaction back. The body
     * runs again from the start when the commit is refused for a conflict,
     * so it must be safe to run more than once and should do nothing outside
     * the database that a second run would repeat. It does not send {@code
     * BEGIN}, {@code COMMIT} or {@code ROLLBACK} itself.
     */
    @FunctionalInterface
    public interface TransactionBody<T> {
        T run(Connection conn) throws SkaidbException;
    }

    /** How many times {@code transaction(body)} runs the body at most. */
    static final int TRANSACTION_ATTEMPTS = 3;
    /** The statement {@code transaction(body)} opens the transaction with. */
    static final String TRANSACTION_BEGIN = "BEGIN";

    /** A transaction helper's arguments, refused before anything is sent. */
    static void checkTransaction(TransactionBody<?> body, int attempts, String begin) {
        if (body == null) throw new SkaidbException("transaction body must not be null");
        if (attempts < 1) throw new SkaidbException("transaction attempts must be >= 1, got " + attempts);
        if (begin == null) throw new SkaidbException("transaction begin statement must not be null");
    }

    /** The database a new session is in until a {@code USE} enters another. */
    static final String DEFAULT_DATABASE = "default";

    /**
     * A session's state as the driver notes it, from {@link
     * Connection#session}: what a new connection has to be given for the
     * session to go on — and what {@link Connection#restore} puts a
     * connection back to.
     */
    public static final class Session {
        /** The session database; empty when none was chosen (the server's {@code default}). */
        public final String database;
        /** The {@code SET CONSISTENCY ...} statement in force, or null: no override. */
        public final String consistency;
        /** The {@code SET SCAN BUDGET ...} statement in force, or null: the server's budget. */
        public final String scanBudget;
        /**
         * The {@code SET SEARCH WAIT ON} statement in force, or null: writes
         * answer without waiting for their rows to be searchable.
         */
        public final String searchWait;

        Session(String database, String consistency, String scanBudget, String searchWait) {
            this.database = database;
            this.consistency = consistency;
            this.scanBudget = scanBudget;
            this.searchWait = searchWait;
        }
    }

    // ---- Connection --------------------------------------------------------

    public static final class Connection implements AutoCloseable {
        private static int nonceCounter = 0;
        /** Volatile: markBroken() closes it from a stream's reader, outside the monitor. */
        private volatile Socket socket;
        /**
         * The TCP connection itself — under TLS, the one beneath the TLS
         * session. It is what the look at an idle connection reads (see
         * peerGone), which is why the socket is opened as a channel at all:
         * every read and write still goes through {@link #socket}'s
         * streams.
         */
        private volatile SocketChannel wire;
        private InputStream in;
        private OutputStream out;
        /** The one byte peerGone() reads into. Guarded by the monitor. */
        private final ByteBuffer probe = ByteBuffer.allocate(1);
        /**
         * Held while peerGone() has the channel in non-blocking mode, and
         * by closeSocket(): closing a TLS socket writes to the channel, and
         * a write that found it non-blocking would be refused outright.
         */
        private final Object wireMode = new Object();
        /** How many threads are in a read or a write on the socket right now; see closeSocket(). */
        private final java.util.concurrent.atomic.AtomicInteger inFlight = new java.util.concurrent.atomic.AtomicInteger();
        /**
         * The most handed to the socket in one read or write. The JDK
         * copies what a channel's socket reads and writes through a direct
         * buffer it keeps with the thread, as large as the largest piece it
         * was ever given: a frame of many megabytes handed over whole would
         * leave that much native memory with every thread that touched one.
         */
        private static final int IO_PIECE = 64 * 1024;
        private int consistency;
        // isUsable() is a pool's health check and must answer while another
        // thread holds this connection's monitor for a running statement, so
        // the three state flags are volatile rather than monitor-guarded.
        // Writes still happen under the monitor wherever check-then-set has
        // to be atomic (see stream()).
        private volatile boolean closed = false;
        /**
         * Transport died, or a stream left the wire at an unknown position:
         * the socket is closed (see markBroken) and the next statement
         * re-dials (see ensureLive).
         */
        private volatile boolean broken = false;
        /** A RowStream owns the wire until it ends; see requireIdle(). */
        private volatile boolean streaming = false;
        /** That RowStream, so {@link #transaction} can end one its body left open. */
        private volatile RowStream openStream;
        /**
         * True from the answer to {@link #transaction}'s begin to the answer
         * to its COMMIT or ROLLBACK: the transaction lives on this socket
         * alone, so meanwhile no statement re-dials (see ensureLive).
         * The helper's thread's alone while it has the connection (see
         * {@link #transacting}), and read under the monitor.
         */
        private boolean inTransaction = false;
        /**
         * True while {@link #transaction} is at work — its begin, its body,
         * its COMMIT or ROLLBACK. The helper's transaction is its own and
         * is not noted a second time (see {@link #noted}). The helper's
         * thread's alone, like {@link #inTransaction}.
         */
        private boolean helping = false;
        /**
         * A transaction the application opened itself is open on this
         * session: set by the answer to a {@code BEGIN} it sent as a
         * statement, cleared by its {@code COMMIT} or {@code ROLLBACK}
         * (see run). It lives on this socket alone, exactly as the
         * helper's does, so meanwhile no statement re-dials (see
         * ensureLive). Guarded by the monitor.
         */
        private boolean noted = false;
        /**
         * The thread whose {@link #transaction} is at work on this
         * connection — from before its begin to after its COMMIT or
         * ROLLBACK — and how deep it is in nested calls; null and 0 when
         * no helper is. Statements of other threads wait their turn (see
         * turn). Guarded by the monitor.
         */
        private Thread transacting;
        private int transactingDepth;
        /** When the socket last gave a frame ({@link System#nanoTime}); see turn(). */
        private volatile long lastFrame;
        /**
         * How long a statement waits for another thread's {@link
         * #transaction} that is not using the connection, in milliseconds;
         * see turn().
         */
        long strandedAfterMillis = 30_000;
        /** The I/O failure that broke the connection, if one did; see lostInTransaction(). */
        private volatile IOException lost;
        /**
         * The statements prepared on this socket's session, by their text,
         * least recently used first. A server holds at most 256 for a
         * connection and refuses a prepare beyond that, so the driver keeps
         * fewer and gives back the slot of each one it lets go (see
         * prepareServer). An id means nothing on another socket: emptied
         * on every re-dial (see ensureLive).
         */
        private final java.util.LinkedHashMap<String, long[]> prepared = new java.util.LinkedHashMap<>(16, 0.75f, true);
        /** How many prepared statements a connection keeps: below the server's 256. */
        static final int PREPARED_MAX = 240;
        // Retained so a reconnect can repeat the original connect exactly.
        private final ConnectOptions opts;
        /**
         * The session database: the connect options' at first, then
         * whichever a USE statement the server accepted has entered ("" =
         * none chosen). It is state of the server-side session, so every
         * dial enters it before anything else is sent (see dial).
         */
        private volatile String database;
        /**
         * The session's consistency override, its scan budget and its
         * search wait: the {@code SET CONSISTENCY ...}, {@code SET SCAN
         * BUDGET ...} and {@code SET SEARCH WAIT ON} statement the server
         * accepted last, each null while its setting is at the server's
         * default ({@code SET SEARCH WAIT OFF} is that default too). State
         * of the server-side session like the database, so every dial
         * sends them again (see dial).
         */
        private volatile String consistencySetting;
        private volatile String scanBudgetSetting;
        private volatile String searchWaitSetting;
        /** SO_TIMEOUT for every read, 0 = none; re-applied on each re-dial. */
        private volatile int readTimeoutMs = 0;
        /** How many times ensureLive re-dialled; see {@link #reconnects()}. */
        private volatile long reconnects = 0;
        /**
         * The {@link Pool} that owns this connection: told each round trip's
         * latency, each transport failure and each write, and asked for the
         * dial order when the connection re-dials. Null outside a pool.
         */
        private volatile Pool pool;
        /** The endpoint ({@code host:port}) the socket reached. */
        volatile String connectedEp;
        // The owning pool's bookkeeping, guarded by the pool's monitor: the
        // member this connection counts against, whether it is checked out,
        // and the affinity key it was checked out under.
        String poolEp;
        boolean poolOut;
        Object poolAffinity;

        Connection(ConnectOptions opts) {
            this(opts, null, null, 0);
        }

        /**
         * Dial {@code order} ({@code host:port} endpoints, best first; null =
         * the seeds, shuffled) on behalf of {@code pool} (null = none), with
         * every read bounded to {@code readTimeoutMs} (0 = none).
         */
        Connection(ConnectOptions opts, Pool pool, java.util.List<String> order, int readTimeoutMs) {
            this.opts = opts;
            this.consistency = opts.consistency;
            this.pool = pool;
            this.readTimeoutMs = readTimeoutMs;
            this.database = opts.database;
            dial(order, true);
        }

        /**
         * Connect, authenticate and enter the session database. Used for the
         * first connect and for every reconnect, so a recovered connection is
         * indistinguishable from a fresh one. With {@code enter} false the
         * session database is not entered: the statement this dial is for
         * is a USE, which decides the database itself (see ensureLive).
         */
        private void dial(java.util.List<String> order, boolean enter) {
            // Try each endpoint until one connects AND authenticates — a node
            // that accepts TCP while unhealthy, or closes the socket before
            // the challenge because it is full, must not swallow the attempt.
            // skaidb is leaderless, so any node serves; shuffled so many
            // clients spread instead of stampeding the first entry. A login
            // refused for its credentials ends the attempt: every node has the
            // same users.
            if (order == null) {
                order = new java.util.ArrayList<>(opts.seeds);
                java.util.Collections.shuffle(order);
            }
            Exception last = null;
            for (String ep : order) {
                int c = ep.lastIndexOf(':');
                String h = c > 0 ? ep.substring(0, c) : ep;
                int p = c > 0 ? Integer.parseInt(ep.substring(c + 1)) : 7000;
                Socket s = null;
                SocketChannel ch = null;
                // As in writeFrame: an interrupt status the thread arrived
                // with must not close the socket it is about to open.
                boolean interrupted = Thread.interrupted();
                try {
                    InetSocketAddress address = new InetSocketAddress(h, p);
                    // A channel refuses an unresolved address without saying which host it was.
                    if (address.isUnresolved()) throw new java.net.UnknownHostException(h);
                    ch = SocketChannel.open();
                    s = ch.socket();
                    s.connect(address, 10_000);
                    s.setTcpNoDelay(true);
                    if (opts.tls) s = tlsWrap(s, p, opts);
                    s.setSoTimeout(readTimeoutMs);
                    socket = s;
                    wire = ch;
                    in = s.getInputStream();
                    out = s.getOutputStream();
                    if (opts.authMechanism.equals(AUTH_CERTIFICATE)) handshakeCertificate(opts.user);
                    else handshake(opts.user, opts.password);
                } catch (IOException | RuntimeException e) {
                    // A refused login must not leave the socket open behind it.
                    if (s != null) {
                        try { s.close(); } catch (IOException ignored) {}
                    }
                    if (ch != null) {
                        try { ch.close(); } catch (IOException ignored) {}
                    }
                    if (interrupted) Thread.currentThread().interrupt();
                    interrupted = false;
                    if (!memberFault(e)) {
                        if (e instanceof SkaidbException) throw (SkaidbException) e;
                        throw new SkaidbException("connect failed: " + reason(e), e);
                    }
                    Pool owner = pool;
                    if (owner != null) owner.failed(ep);
                    last = e;
                    continue;
                } finally {
                    if (interrupted) Thread.currentThread().interrupt();
                }
                connectedEp = ep;
                sendHello();
                // The session database is per-connection state, so every
                // dial enters it: the options' on the first connect, on a
                // re-dial the one the session was in — a USE statement may
                // have changed it since. A statement must never run in
                // another database than the one the application chose, so
                // a refusal here fails the dial, and the statement with it.
                // So are the session's settings: its consistency override,
                // then its scan budget, then its search wait. A statement must not run under
                // other settings than the application set either.
                String db = database;
                try {
                    if (enter && !db.isEmpty()) sendOwn(use(db));
                    String setting = consistencySetting;
                    if (setting != null) sendOwn(setting);
                    setting = scanBudgetSetting;
                    if (setting != null) sendOwn(setting);
                    setting = searchWaitSetting;
                    if (setting != null) sendOwn(setting);
                } catch (RuntimeException e) {
                    // No connection comes of this dial, so nothing would
                    // close its socket later: the session the server
                    // opened for it must not outlive the refusal.
                    closeSocket();
                    throw e;
                }
                return;
            }
            throw new SkaidbException("no reachable endpoint in " + String.join(", ", order)
                    + (last == null ? "" : ": " + reason(last)), last);
        }

        /**
         * A statement the driver sends on its own account to put a session
         * where it belongs — a dial's, for the new session; restore's, for
         * the one a pool takes back. Sent on the socket as it is: if that
         * is gone the caller has failed, and it is not replaced from in
         * here (by a dial inside the dial, say). Nor is it a statement of
         * the application's for a pool to remember a write by.
         */
        private void sendOwn(String sql) {
            byte[] body = sql.getBytes(StandardCharsets.UTF_8);
            roundtrip(new Buf().u8(1).u8(consistency).u32(body.length).raw(body).toBytes());
            noteSession(sql);
        }

        /** The statement that enters database {@code db}. */
        private static String use(String db) {
            return "USE \"" + db.replace("\"", "\"\"") + "\"";
        }

        /**
         * The session as the driver has noted it: its database and its
         * settings. With {@link #restore}, what a pool of your own needs to
         * hand every borrower the same session (a {@link Pool} does it by
         * itself).
         */
        public Session session() {
            return new Session(database, consistencySetting, scanBudgetSetting, searchWaitSetting);
        }

        /**
         * Put the session back to {@code state} — typically what {@link
         * #session} returned before the connection was lent out: a
         * transaction the application left open is rolled back, then the
         * database is entered ({@code USE}), the scan budget, the search
         * wait and the consistency override set again or put back to their
         * defaults ({@code SET SCAN BUDGET DEFAULT}, {@code SET SEARCH WAIT
         * DEFAULT}, {@code SET CONSISTENCY DEFAULT}). Only what differs is
         * sent, so a session nobody changed costs no round trip.
         *
         * <p>False when the session could not be put back — the connection
         * is gone, closed or still streaming, or the server refused one of
         * the statements (a server older than 0.349 does not know {@code
         * SET CONSISTENCY DEFAULT}). The connection is then in nobody's
         * session and must not be handed on: close it.
         */
        public synchronized boolean restore(Session state) {
            if (state == null) throw new SkaidbException("session state must not be null");
            // A connection the server has closed meanwhile is not dialled
            // again just to be put back: it has no session to speak of.
            look();
            if (!isUsable()) return false;
            try {
                if (noted) {
                    sendOwn("ROLLBACK");
                    noted = false;
                }
                if (!home(database).equals(home(state.database))) {
                    sendOwn(use(home(state.database)));
                    database = state.database;
                }
                if (!java.util.Objects.equals(scanBudgetSetting, state.scanBudget))
                    sendOwn(state.scanBudget == null ? "SET SCAN BUDGET DEFAULT" : state.scanBudget);
                if (!java.util.Objects.equals(searchWaitSetting, state.searchWait))
                    sendOwn(state.searchWait == null ? "SET SEARCH WAIT DEFAULT" : state.searchWait);
                if (!java.util.Objects.equals(consistencySetting, state.consistency))
                    sendOwn(state.consistency == null ? "SET CONSISTENCY DEFAULT" : state.consistency);
                return isUsable();
            } catch (RuntimeException e) {
                return false;
            }
        }

        /** The database a session with {@code database} noted is in: none chosen is the server's default. */
        private static String home(String database) {
            return database.isEmpty() ? DEFAULT_DATABASE : database;
        }

        /**
         * Best-effort self-identification: fills the server's {@code drivers}
         * table client_name/client_version. An old server answers the unknown
         * opcode with an error frame, which is ignored — identity is
         * telemetry, never load-bearing.
         */
        private void sendHello() {
            try {
                byte[] name = "java".getBytes(StandardCharsets.UTF_8);
                byte[] ver = VERSION.getBytes(StandardCharsets.UTF_8);
                Buf req = new Buf();
                req.u8(8).u32(name.length).raw(name).u32(ver.length).raw(ver);
                writeFrame(req.toBytes());
                readFrame();
            } catch (IOException | SkaidbException e) {
                // telemetry only
            }
        }

        /**
         * Upgrade a connected socket to TLS. A server with client_tls =
         * required refuses plaintext outright, so without this such a cluster
         * is simply unreachable. The SNI name must match a SAN on the server
         * certificate — skaidb's own certs carry DNS:skaidb, which is usually
         * NOT the address you dialled, hence the separate knob.
         */
        private static Socket tlsWrap(Socket raw, int port, ConnectOptions o) throws IOException {
            String caFile = o.tlsCa;
            boolean insecure = o.tlsInsecure;
            String serverName = o.tlsServerName;
            try {
                javax.net.ssl.SSLContext ctx = javax.net.ssl.SSLContext.getInstance("TLS");
                javax.net.ssl.TrustManager[] tm = null;
                if (insecure) {
                    // Encrypts, but authenticates nothing: a man in the middle
                    // can present any certificate. Development only.
                    tm = new javax.net.ssl.TrustManager[] { new javax.net.ssl.X509TrustManager() {
                        public void checkClientTrusted(java.security.cert.X509Certificate[] c, String t) {}
                        public void checkServerTrusted(java.security.cert.X509Certificate[] c, String t) {}
                        public java.security.cert.X509Certificate[] getAcceptedIssuers() {
                            return new java.security.cert.X509Certificate[0];
                        }
                    } };
                } else if (caFile != null && !caFile.isEmpty()) {
                    java.security.KeyStore ks = java.security.KeyStore.getInstance(
                            java.security.KeyStore.getDefaultType());
                    ks.load(null, null);
                    java.security.cert.CertificateFactory cf =
                            java.security.cert.CertificateFactory.getInstance("X.509");
                    int i = 0;
                    try (java.io.InputStream fin = java.nio.file.Files.newInputStream(
                            java.nio.file.Paths.get(caFile))) {
                        for (java.security.cert.Certificate c : cf.generateCertificates(fin)) {
                            ks.setCertificateEntry("ca" + (i++), c);
                        }
                    }
                    if (i == 0) throw new SkaidbException("no certificates found in tls_ca " + caFile);
                    javax.net.ssl.TrustManagerFactory tmf = javax.net.ssl.TrustManagerFactory
                            .getInstance(javax.net.ssl.TrustManagerFactory.getDefaultAlgorithm());
                    tmf.init(ks);
                    tm = tmf.getTrustManagers();
                }
                javax.net.ssl.KeyManager[] km = null;
                if (!o.tlsClientCert.isEmpty()) km = clientKeyManagers(o.tlsClientCert, o.tlsClientKey);
                ctx.init(km, tm, null);
                javax.net.ssl.SSLSocket ss = (javax.net.ssl.SSLSocket) ctx.getSocketFactory()
                        .createSocket(raw, serverName, port, true);
                ss.setUseClientMode(true);
                javax.net.ssl.SSLParameters params = ss.getSSLParameters();
                params.setServerNames(java.util.Collections.singletonList(
                        new javax.net.ssl.SNIHostName(serverName)));
                if (!insecure) params.setEndpointIdentificationAlgorithm("HTTPS");
                ss.setSSLParameters(params);
                ss.startHandshake();
                return ss;
            } catch (java.security.GeneralSecurityException e) {
                throw new SkaidbException("TLS setup failed: " + e.getMessage(), e);
            }
        }

        /** Override the consistency level for subsequent statements. */
        public Connection setConsistency(int level) {
            if (level < 0 || level > 2) throw new SkaidbException("bad consistency " + level);
            this.consistency = level;
            return this;
        }

        /**
         * Make this session's writes answer only once their rows are
         * searchable ({@code true}: {@code SET SEARCH WAIT ON}), or answer
         * at once again ({@code false}: {@code SET SEARCH WAIT DEFAULT}).
         * With it on, an {@code INSERT}, {@code UPDATE} or {@code DELETE}
         * outside a transaction answers once its full-text search indexes
         * are committed on the members holding them, up to the statement
         * timeout; a search that follows sees the write. A wait that fell
         * short fails the statement with {@code search wait not met: the
         * write is applied, ...} — the write IS applied.
         *
         * <p>The same setting as the statement itself: either one sets it,
         * either one clears it. Like the scan budget it is the session's —
         * sent again on a re-dial, put back when a {@link Pool} takes the
         * connection back. Needs a server that knows {@code SET SEARCH
         * WAIT}; an older one refuses it, and nothing is noted.
         */
        public Connection setSearchWait(boolean on) {
            execute(on ? "SET SEARCH WAIT ON" : "SET SEARCH WAIT DEFAULT");
            return this;
        }

        /** Prepare a parameterized statement (use {@code ?} placeholders). */
        public Query prepare(String sql) { return new Query(this, sql); }

        /**
         * Run a statement with no parameters; returns affected rows, or -1
         * for DDL.
         *
         * <p>A transaction written by hand is sent this way, and the
         * connection keeps track of it: a statement whose first word is
         * {@code BEGIN} opens it when the server accepts it, and {@code
         * COMMIT [TRANSACTION]} or {@code ROLLBACK [TRANSACTION]} ends it,
         * whatever the server answers. In between, the transaction stays on
         * the socket it began on, as {@link #transaction(TransactionBody)}'s
         * does: once that connection is lost nothing re-dials, and every
         * statement throws {@code the connection was lost during the
         * transaction} without being sent — on a new session it would be
         * committed on its own. The application then ends the transaction
         * as it would have: {@code ROLLBACK} succeeds without being sent
         * (the server discarded the transaction with the connection) and
         * {@code COMMIT} throws that error, saying that nothing was
         * committed; after either the next statement re-dials. When the
         * connection is lost under the {@code COMMIT} itself, its error
         * says that the outcome is unknown. The same holds on every path a
         * statement without parameters takes ({@link #query}, {@link
         * #executeRaw}, {@link #stream(String)}).
         */
        public long execute(String sql) { return new Query(this, sql).executeUpdate(); }

        /** Run a SELECT with no parameters. */
        public ResultSet query(String sql) { return new Query(this, sql).executeQuery(); }

        /**
         * Send {@code sql} verbatim as one statement ({@code ?} is not a
         * placeholder here) and report whichever kind of answer it produced.
         */
        public Result executeRaw(String sql) {
            Object res = run(sql, true);
            if (res instanceof ResultSet) return new Result((ResultSet) res, -1L);
            return new Result(null, (Long) res);
        }

        /**
         * Run {@code body} in a transaction opened with {@code BEGIN}, at
         * most three times: {@link #transaction(TransactionBody, int, String)
         * transaction(body, 3, "BEGIN")}.
         */
        public <T> T transaction(TransactionBody<T> body) {
            return transaction(body, TRANSACTION_ATTEMPTS, TRANSACTION_BEGIN);
        }

        /**
         * Run {@code body} in a transaction opened with {@code BEGIN}, at
         * most {@code attempts} times: {@link #transaction(TransactionBody,
         * int, String) transaction(body, attempts, "BEGIN")}.
         */
        public <T> T transaction(TransactionBody<T> body, int attempts) {
            return transaction(body, attempts, TRANSACTION_BEGIN);
        }

        /**
         * Run {@code body} in a transaction on this connection and return
         * what it returned, running it again when the commit is refused for
         * a conflict.
         *
         * <pre>{@code
         * long left = conn.transaction(c -> {
         *     c.execute("UPDATE stock SET n = n - 1 WHERE id = 7");
         *     Skaidb.ResultSet rs = c.query("SELECT n FROM stock WHERE id = 7");
         *     rs.next();
         *     return rs.getLong("n");
         * });
         * }</pre>
         *
         * <p>{@code begin} is sent verbatim ({@code BEGIN} on a standalone
         * server, {@code BEGIN ATOMIC} or {@code BEGIN ATOMIC PARTITION (col
         * = literal)} on a cluster), then {@code body} runs with this
         * connection, then {@code COMMIT} is sent:
         * <ul>
         * <li>{@code begin} is refused: its error is thrown. The body does
         *     not run and nothing else is sent — its statements would
         *     autocommit one by one.</li>
         * <li>The body throws: {@code ROLLBACK} is sent, whatever answers it
         *     is ignored, and the body's exception is thrown as it is. The
         *     body is not run again, not even for a {@link
         *     TransactionConflictException}.</li>
         * <li>{@code COMMIT} succeeds: the body's value is returned.</li>
         * <li>{@code COMMIT} is refused with a {@link
         *     TransactionConflictException}: nothing was committed and the
         *     transaction is over, so everything starts over from {@code
         *     begin}, at once — the other writer has finished, and the next
         *     run reads the rows as they are now. The conflict of run number
         *     {@code attempts} is thrown.</li>
         * <li>{@code COMMIT} fails for any other reason: that error is
         *     thrown. No retry and no {@code ROLLBACK}: a failed commit has
         *     ended the transaction.</li>
         * </ul>
         *
         * <p>The body may run more than once, so it must be safe to repeat
         * and should do nothing outside the database that a second run would
         * repeat. It must end every {@link RowStream} it opens: while one
         * owns the wire neither {@code COMMIT} nor {@code ROLLBACK} can be
         * sent, so one it leaves open is closed for it (see {@link
         * RowStream#close}) and the transaction is rolled back, never
         * committed — the body's exception is thrown, or {@code connection
         * is busy streaming} when the body returned.
         *
         * <p>A transport failure is the usual {@link SkaidbException} and is
         * never retried here. The server discards a transaction with its
         * socket, so the transaction never leaves the socket {@code begin}
         * was answered on: {@code begin} re-dials a broken connection as
         * any statement does, but from its answer to the end nothing does.
         * After a failure in the body nothing is rolled back (there is
         * nothing left to), and a body that swallows the failure finds
         * every later statement refused with {@code the connection was lost
         * during the transaction} — it is not sent on a new session, where
         * it would be committed on its own — and gets that error instead of
         * a commit. A failure under {@code COMMIT} itself is thrown as it
         * is: the server may or may not have applied the transaction. Once
         * the helper has returned, the connection re-dials on its next
         * statement as after any transport failure.
         *
         * <p>From {@code begin} to the end the connection is the calling
         * thread's: statements other threads send on a shared connection
         * wait for the transaction instead of running inside it. Run every
         * statement of the body on the body's own thread. A body that
         * hands one to another thread and waits for that thread would wait
         * for ever — the thread for the transaction, the transaction for
         * the thread — so a statement that has waited 30 seconds for a
         * transaction whose thread did not use the connection in all that
         * time gives up: it throws {@code connection is busy in another
         * thread's transaction}, and the body's wait ends with it. A
         * transaction that is at work is waited for, however long it
         * takes.
         *
         * @param attempts how many times the body may run; at least 1
         * @param begin the statement that opens the transaction
         * @throws SkaidbException {@code attempts} below 1, or a null {@code
         *     body} or {@code begin}, before anything is sent
         */
        public <T> T transaction(TransactionBody<T> body, int attempts, String begin) {
            checkTransaction(body, attempts, begin);
            // From here to the end the connection is this thread's: the
            // statements of other threads wait (see turn).
            synchronized (this) {
                turn();
                transacting = Thread.currentThread();
                transactingDepth++;
            }
            // The helper keeps its own account of its transaction (see
            // inTransaction): what it sends is not noted as a transaction
            // of the application's.
            boolean outerHelp = helping;
            helping = true;
            try {
                return transact(body, attempts, begin);
            } finally {
                helping = outerHelp;
                synchronized (this) {
                    if (--transactingDepth == 0) {
                        transacting = null;
                        notifyAll();
                    }
                }
            }
        }

        /**
         * Wait for this thread's turn on the connection: while {@link
         * #transaction} is at work for another thread, a statement must
         * neither run inside that transaction nor between its statements,
         * so it waits for the transaction to end. Called under the monitor
         * — which the wait gives up — before anything else a statement
         * does.
         *
         * <p>It does not wait for ever. A transaction's body that hands a
         * statement on this connection to another thread and then waits
         * for that thread can never return: the thread waits here for the
         * transaction, the transaction for the thread. Nothing the driver
         * can see tells that from a transaction that is merely slow — but
         * a transaction whose thread is waiting sends nothing. So the wait
         * ends, with an error, when the socket has given the transaction
         * no frame for {@link #strandedAfterMillis} of this thread's
         * waiting; while the transaction keeps using the connection it is
         * waited for, however long it takes.
         */
        private void turn() {
            Thread me = Thread.currentThread();
            if (transacting == null || transacting == me) return;
            long since = System.nanoTime();
            boolean interrupted = false;
            try {
                while (transacting != null && transacting != me) {
                    long last = lastFrame;
                    long idle = System.nanoTime() - (last - since > 0 ? last : since);
                    long left = strandedAfterMillis - idle / 1_000_000;
                    if (left <= 0) {
                        throw new SkaidbException("connection is busy in another thread's transaction: thread \""
                            + transacting.getName() + "\" has a transaction open on it and has not used it for "
                            + strandedAfterMillis / 1000.0 + " s while this statement waited. If that thread is "
                            + "waiting for this one, neither can go on: run every statement of a transaction's body on "
                            + "the body's own thread, and give other threads a connection of their own (a Pool)");
                    }
                    try {
                        wait(left);
                    } catch (InterruptedException e) {
                        interrupted = true;   // as deaf to it as the wait for the monitor would be
                    }
                }
            } finally {
                if (interrupted) Thread.currentThread().interrupt();
            }
        }

        private <T> T transact(TransactionBody<T> body, int attempts, String begin) {
            for (int attempt = 1; ; attempt++) {
                // Nothing is open yet, so begin re-dials a broken connection
                // as any statement does. A refused BEGIN is thrown from
                // here: going on would autocommit every statement of the body.
                run(begin, true);
                boolean outer = inTransaction;
                inTransaction = true;
                try {
                    T value;
                    try {
                        value = body.run(this);
                    } catch (Throwable t) {
                        endLeftStream();
                        rollbackQuietly();
                        throw t;
                    }
                    if (endLeftStream()) {
                        // What the body returned may be that stream, and
                        // nothing says it read what it meant to: no COMMIT.
                        rollbackQuietly();
                        throw new SkaidbException(
                            "connection is busy streaming: the transaction's body returned with a RowStream "
                            + "open, so the transaction was rolled back; finish or close() every RowStream "
                            + "from Connection.stream() inside the body");
                    }
                    // The body swallowed a transport failure: no COMMIT
                    // goes out, least of all on a session that never saw
                    // the BEGIN.
                    if (broken) throw lostInTransaction();
                    try {
                        run("COMMIT", true);
                        return value;
                    } catch (TransactionConflictException e) {
                        // Nothing was committed and the transaction is over.
                        // The other writer has finished, so the next run reads
                        // the rows as they are now: no wait before it.
                        if (attempt >= attempts) throw e;
                    }
                } finally {
                    inTransaction = outer;
                }
            }
        }

        /**
         * End the RowStream the body left open, if it left one; true if it
         * did. While the stream owned the wire neither COMMIT nor ROLLBACK
         * could be sent, and the transaction would stay open on a live
         * socket for whatever runs once the stream is closed to join. So it
         * is closed here: drained, which leaves the wire to the ROLLBACK
         * that follows, or — when the rest cannot be read off it — the
         * connection is marked broken and the server drops the transaction
         * with the socket.
         */
        private boolean endLeftStream() {
            RowStream left = openStream;
            if (left == null) return false;
            left.close();
            return true;
        }

        /**
         * Roll back after the body failed, never replacing the body's error:
         * a server older than 0.347 answers a {@code ROLLBACK} with nothing
         * open with an error, and the round trip itself can fail. Not sent
         * once the socket of the transaction is gone — the server discarded
         * the transaction with it.
         */
        private void rollbackQuietly() {
            if (!isUsable()) return;
            try {
                run("ROLLBACK", true);
            } catch (RuntimeException ignored) {
                // clean-up only
            }
        }

        /**
         * What a statement of {@link #transaction} gets — the helper's own
         * COMMIT included — instead of being sent once the transaction's
         * connection is gone: a transport error, its cause the I/O failure
         * that broke the connection.
         */
        private SkaidbException lostInTransaction() {
            return new SkaidbException(LOST_IN_TRANSACTION + "; the server discarded it", lost);
        }

        /**
         * Whether {@code sql} ends the transaction the application opened
         * itself: {@link #ENDS_COMMIT}, {@link #ENDS_ROLLBACK}, or 0 —
         * always 0 with none noted, where {@code COMMIT} and {@code
         * ROLLBACK} are statements like any other.
         */
        private int ending(String sql) {
            return noted && !helping ? endsTransaction(sql) : 0;
        }

        /**
         * The application ends its transaction and the transaction's
         * connection is gone: answered here, since on a new session there
         * is nothing to commit or to roll back. The server discarded the
         * transaction with the connection, so a {@code ROLLBACK} has
         * happened — its answer is the server's (no row count) — and a
         * {@code COMMIT} has failed. Either way the transaction is over,
         * and the next statement re-dials.
         */
        private long endLost(int ends) {
            noted = false;
            if (ends == ENDS_ROLLBACK) return -1L;
            throw new SkaidbException(
                LOST_IN_TRANSACTION + "; the server discarded it and nothing was committed", lost);
        }

        /**
         * What the statement that ends the application's transaction
         * throws when {@code e} answered it: {@code e}, and the transaction
         * is over — a refused {@code COMMIT} has ended it too (PROTOCOL.md
         * §6 rule 6). When the connection was lost under the {@code COMMIT}
         * itself the server may or may not have applied it, and the error
         * says so.
         */
        private RuntimeException ended(int ends, RuntimeException e) {
            if (ends == 0) return e;
            noted = false;
            if (ends == ENDS_COMMIT && e.getCause() instanceof IOException)
                return new SkaidbException(e.getMessage() + "; the connection was lost under the COMMIT, "
                    + "so whether the transaction was committed is unknown", e.getCause());
            return e;
        }

        /** One change captured by a stream. */
        public static final class Event {
            /** Log position: keep the last one to resume. */
            public final String id;
            public final String op;
            public final Object key;
            public final Object ts;
            public final Object doc;

            Event(String id, String op, Object key, Object ts, Object doc) {
                this.id = id; this.op = op; this.key = key; this.ts = ts; this.doc = doc;
            }
        }

        /** What to do with each event; return false to stop subscribing. */
        public interface EventHandler { boolean handle(Event ev); }

        /**
         * Deliver a stream's events to {@code handler} as they arrive,
         * blocking until the handler returns false.
         *
         * <p>A dependency-free helper over the stream's log: it pages the log
         * with the keyset cursor. {@code Event.id} is the position — keep the
         * last one and pass it as {@code after} to resume exactly where you
         * stopped, across restarts.
         *
         * <p>This polls; for push delivery subscribe to
         * {@code $stream/<db>/<name>} with any MQTT client instead. The
         * events are identical. Interrupting the thread returns, with its
         * interrupt status set — whether it was pausing between two polls
         * or waiting for the server to answer one.
         */
        public void subscribe(String stream, String after, EventHandler handler) {
            String log = "_stream_" + stream;
            String cur = after;
            while (true) {
                ResultSet rs;
                try {
                    if (cur == null) {
                        rs = prepare("SELECT id, op, k, ts, doc FROM " + log
                                + " ORDER BY id LIMIT 500").executeQuery();
                    } else {
                        rs = prepare("SELECT id, op, k, ts, doc FROM " + log
                                + " WHERE id > ? ORDER BY id LIMIT 500").setString(1, cur).executeQuery();
                    }
                } catch (SkaidbException e) {
                    // Interrupted while a poll waited for the server: that
                    // ends subscribe as an interrupt in the pause below does
                    // — it is no failure of the stream.
                    if (e.getCause() instanceof java.nio.channels.ClosedByInterruptException) return;
                    throw e;
                }
                int n = 0;
                while (rs.next()) {
                    cur = rs.getString("id");
                    n++;
                    if (!handler.handle(new Event(cur, rs.getString("op"),
                            rs.getObject("k"), rs.getObject("ts"), rs.getObject("doc")))) {
                        return;
                    }
                }
                if (n == 0) {
                    try {
                        Thread.sleep(500);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            }
        }

        /**
         * False once closed, once a transport error broke the socket, and
         * while a {@link RowStream} still owns the wire: a {@link Pool} must
         * never hand out a connection whose next frame belongs to somebody
         * else's result set.
         */
        public boolean isUsable() { return !closed && !broken && !streaming; }

        /**
         * The session database: the {@code database} the connection was
         * opened with, or the one the last {@code USE} statement the server
         * accepted has entered since (see {@link ConnectOptions#database}).
         * Empty when none was chosen — the session is then in the server's
         * {@code default} database.
         */
        public String database() { return database; }

        /**
         * How many times this connection has re-dialled after a transport
         * failure. A re-dial puts the session back where it was: its
         * database, its {@code SET CONSISTENCY} override, its {@code
         * SET SCAN BUDGET} and its {@code SET SEARCH WAIT ON} are sent again, and its prepared statements
         * are prepared again when they are next used. A transaction is
         * never re-dialled out of:
         * from the answer to its {@code BEGIN} — the helper's, or one the
         * application sent itself — to its {@code COMMIT} or {@code
         * ROLLBACK} a lost connection is reported, not replaced.
         */
        public long reconnects() { return reconnects; }

        /**
         * Bound every read on this connection to {@code millis} (0 = wait
         * forever, the default). A read that times out throws and marks the
         * connection broken — the server may still be running the statement
         * and its answer would arrive out of turn — so the socket is closed
         * and the next statement re-dials. Applies to later re-dials too.
         */
        public synchronized void setReadTimeout(int millis) {
            if (millis < 0) throw new SkaidbException("read timeout must be >= 0");
            readTimeoutMs = millis;
            try {
                if (socket != null) socket.setSoTimeout(millis);
            } catch (IOException e) {
                markBroken(e);
            }
        }

        /** The read timeout in milliseconds; 0 = none. */
        public int getReadTimeout() { return readTimeoutMs; }

        @Override public void close() {
            if (closed) return;
            closed = true;
            closeSocket();
            // Closed while checked out instead of returned: the pool stops
            // counting it against its member.
            Pool owner = pool;
            if (owner != null) owner.closedOut(this);
        }

        // -- what a pool is told --

        /** A transport failure on an open connection counts against its member. */
        private void observeFailure() {
            Pool owner = pool;
            String ep = connectedEp;
            if (owner != null && ep != null && !closed) owner.failed(ep);
        }

        /** A request's first response frame arrived {@code nanos} after it was sent. */
        private void observeRoundTrip(long nanos) {
            Pool owner = pool;
            if (owner != null) owner.roundTrip(this, nanos);
        }

        /**
         * A statement succeeded: the session may have changed with it (see
         * noteSession), and a pool with read-your-writes on remembers
         * which member took a write.
         */
        void noteStatement(String sql) {
            noteSession(sql);
            Pool owner = pool;
            if (owner != null && isWrite(sql)) owner.wrote(this);
        }

        /**
         * What a statement the server accepted has changed in the session,
         * and a new connection has to be given again: a USE its database,
         * a SET CONSISTENCY, SET SCAN BUDGET or SET SEARCH WAIT that
         * setting — or, with DEFAULT (or a search wait's OFF), nothing any
         * more. And a BEGIN of the application's has
         * opened a transaction.
         */
        private void noteSession(String sql) {
            String entered = usedDatabase(sql);
            if (entered != null) database = entered;
            String[] set = sessionSetting(sql);
            if (set != null) {
                if (set[0].equals("consistency")) consistencySetting = set[1];
                else if (set[0].equals("search wait")) searchWaitSetting = set[1];
                else scanBudgetSetting = set[1];
            }
            if (!helping && beginsTransaction(sql)) noted = true;
        }

        /**
         * What to note for a statement that ran prepared, its values sent
         * beside it: the statement itself — or, for a session setting, the
         * statement with its values written into it, which is what a new
         * connection has to be sent.
         */
        String withValues(String sql, Object[] params) {
            if (params.length == 0 || sessionSetting(sql) == null) return sql;
            try {
                return bind(sql, params);
            } catch (SkaidbException e) {
                return sql;   // a value with no literal form: no setting takes one
            }
        }

        // -- framing --
        //
        // The socket is a channel's (see wire), and a channel's blocking
        // read or write ends when its thread is interrupted — by closing
        // the channel. A thread that merely arrives with its interrupt
        // status set (it was interrupted earlier and goes on, to clean up,
        // say) must not lose its statement and its connection for that, so
        // the status is taken off for the I/O and put back after it. An
        // interrupt that arrives while the thread waits in the read does
        // end the wait: the statement fails with a transport error.
        private void writeFrame(byte[] payload) throws IOException {
            boolean interrupted = Thread.interrupted();
            inFlight.incrementAndGet();
            try {
                if (closed) throw new java.net.SocketException("Socket closed");   // see closeSocket()
                out.write(new byte[]{
                    (byte) (payload.length >>> 24), (byte) (payload.length >>> 16),
                    (byte) (payload.length >>> 8), (byte) payload.length});
                for (int off = 0; off < payload.length; off += IO_PIECE) {
                    out.write(payload, off, Math.min(payload.length - off, IO_PIECE));
                }
                out.flush();
            } finally {
                inFlight.decrementAndGet();
                if (interrupted) Thread.currentThread().interrupt();
            }
        }

        private byte[] readFrame() throws IOException {
            boolean interrupted = Thread.interrupted();
            inFlight.incrementAndGet();
            try {
                if (closed) throw new java.net.SocketException("Socket closed");   // see closeSocket()
                byte[] head = new byte[4];
                readFully(head);
                int len = ((head[0] & 0xff) << 24) | ((head[1] & 0xff) << 16)
                        | ((head[2] & 0xff) << 8) | (head[3] & 0xff);   // big-endian
                byte[] buf = new byte[len];
                readFully(buf);
                return buf;
            } finally {
                lastFrame = System.nanoTime();
                inFlight.decrementAndGet();
                if (interrupted) Thread.currentThread().interrupt();
            }
        }

        private void readFully(byte[] buf) throws IOException {
            for (int off = 0; off < buf.length; ) {
                int n = in.read(buf, off, Math.min(buf.length - off, IO_PIECE));
                // The socket ended where a frame was due: the server hung up.
                // The JDK reports that without any message, and the caller's
                // error would read "query failed: null".
                if (n < 0) throw new EOFException(CLOSED_BY_SERVER);
                off += n;
            }
        }

        /**
         * Close the socket, whoever may be using it. Closing a TLS socket
         * first sends the session's close_notify — and where another thread
         * is in a read or a write on the socket, that would wait for it (on
         * JDK 11 for as long as the read lasts). So then the TCP connection
         * under the session is closed first: the other thread's read ends
         * at once, and nobody is left to notify.
         *
         * <p>close() may come from any thread at any moment of another
         * thread's statement, so two things keep that statement out of the
         * way of the close_notify. A thread counts itself in ({@link
         * #inFlight}) before it looks at {@code closed}, and close() sets
         * {@code closed} before it looks at the count: one of the two sees
         * the other, so a thread that was not counted here does not start
         * reading after it. And the look at an idle connection, which has
         * the channel in non-blocking mode for an instant, holds {@link
         * #wireMode} for that instant, as this does throughout.
         */
        private void closeSocket() {
            synchronized (wireMode) {
                Socket s = socket;
                SocketChannel ch = wire;
                if (ch != null && inFlight.get() > 0) {
                    try { ch.close(); } catch (IOException ignored) {}
                }
                if (s != null) {
                    try {
                        s.close();
                    } catch (IOException | RuntimeException ignored) {
                        // already gone, or the TLS session could not say goodbye
                    }
                }
                // Whatever the TLS socket made of its close: the TCP connection ends here.
                if (ch != null) {
                    try { ch.close(); } catch (IOException ignored) {}
                }
            }
        }

        /**
         * The look at an idle connection, before a request is written to
         * it: what has ended it, or null. Between statements the server
         * sends nothing, so anything there is to read — the end of the
         * stream, a reset, bytes nobody asked for — means the connection
         * is gone; a restart, a failover or an idle timeout has closed it.
         * Without the look the request would be WRITTEN first, which over
         * a real network still succeeds on such a socket, and only the
         * read would fail — when the statement can no longer be sent again
         * (it may have run).
         *
         * <p>It costs no round trip: one read of the TCP connection that
         * does not wait. Under TLS that is the socket beneath the session,
         * not the decrypted stream — and a byte it takes from there is a
         * byte of a TLS record, which is why whatever it reads condemns
         * the connection: nothing is ever read from it again. Callers hold
         * the monitor and have made sure no stream owns the wire.
         */
        private IOException peerGone() {
            SocketChannel ch = wire;
            try {
                probe.clear();
                int n;
                synchronized (wireMode) {
                    ch.configureBlocking(false);
                    try {
                        n = ch.read(probe);
                    } finally {
                        ch.configureBlocking(true);
                    }
                }
                if (n == 0) return null;
                return new EOFException(n < 0 ? CLOSED_BY_SERVER : "the server sent data nobody asked for");
            } catch (IOException e) {
                return e;   // a reset, or closed under the look
            }
        }

        /**
         * Look at the connection if it is idle (see peerGone) and mark it
         * broken — its socket closed — if the server has ended it. Called
         * under the monitor before a request is written.
         */
        private void look() {
            if (closed || broken || streaming) return;
            IOException gone = peerGone();
            if (gone != null) markBroken(gone);
        }

        /**
         * {@link #isUsable} after a look at the socket: false too for a
         * connection the server closed while it sat idle. What a pool asks
         * of an idle connection before it hands it out.
         */
        synchronized boolean stillUsable() {
            look();
            return isUsable();
        }

        // -- handshake --
        private void handshake(String user, String password) throws IOException {
            String clientNonce;
            synchronized (Connection.class) { clientNonce = "jv" + (++nonceCounter) + "." + System.nanoTime(); }

            Buf start = new Buf();
            start.u8(10).str(user).str(clientNonce);
            writeFrame(start.toBytes());

            Reader r = new Reader(readFrame());
            if (r.u8() != 11) throw new SkaidbException("bad handshake challenge");
            byte[] salt = r.blob();
            int iterations = r.u32();
            String serverNonce = r.text();

            byte[] authMessage = scramAuthMessage(user, clientNonce, serverNonce, salt, iterations);
            byte[] salted = scramSaltedPassword(password, salt, iterations);
            byte[][] proofAndSig = scramProof(salted, authMessage);

            Buf finish = new Buf();
            finish.u8(12).raw(proofAndSig[0]);
            writeFrame(finish.toBytes());

            Reader r2 = new Reader(readFrame());
            if (r2.u8() != 13) throw new SkaidbException("bad handshake outcome");
            if (r2.u8() == 1) {
                byte[] serverSig = r2.take(32);
                if (!password.isEmpty() && !MessageDigest.isEqual(serverSig, proofAndSig[1]))
                    throw new SkaidbException("server signature mismatch (mutual auth failed)");
            } else {
                throw new SkaidbException("authentication denied: " + r2.text());
            }
        }

        /**
         * EXTERNAL (PROTOCOL.md §2.4): the TLS client certificate is the
         * credential and its Common Name the user; {@code user} is empty or
         * must equal it. No exchange follows AuthStart, and the outcome's
         * 32 zero bytes are NOT verified — TLS already authenticated the server.
         */
        private void handshakeCertificate(String user) throws IOException {
            writeFrame(externalAuthStart(user));
            Reader r = new Reader(readFrame());
            if (r.u8() != 13) throw new SkaidbException("bad handshake outcome");
            if (r.u8() != 1) throw new SkaidbException("authentication denied: " + r.text());
        }

        /**
         * Refuse a statement while a {@link RowStream} still owns the wire.
         *
         * <p>The protocol allows one exchange at a time, so a statement sent
         * mid-stream would read that stream's chunks as its own answer and
         * desync both. The obvious guard — holding the connection's monitor
         * for the stream's lifetime — is not expressible in Java: {@code
         * synchronized} cannot outlive the method that hands the stream back,
         * and a stream is often closed on a different thread than opened it.
         * So a flag marks the wire busy and the loser gets a clear error
         * instead of corruption. It is also deliberately NOT enforced by
         * blocking: the caller of stream() may sit on the stream for minutes,
         * and a silent multi-minute stall reads as a hung database.
         */
        private void requireIdle() {
            if (streaming) throw new SkaidbException(
                "connection is busy streaming: finish or close() the RowStream from "
                + "Connection.stream() before running another statement on this connection");
        }

        // -- query: returns the raw response Reader positioned after the tag --
        synchronized Object run(String sql, boolean wantRows) {
            return run(sql, wantRows, consistency);
        }

        /** {@link #run(String, boolean)} at an explicit consistency level. */
        synchronized Object run(String sql, boolean wantRows, int level) {
            turn();
            // The COMMIT or ROLLBACK of a transaction the application
            // opened itself ends it — whatever answers it, and here and
            // now when its connection is already gone.
            int ends = ending(sql);
            if (ends != 0) look();   // lost while idle is lost before the COMMIT, not under it
            if (ends != 0 && broken) return endLost(ends);
            boolean nowhere = ensureLive(usedDatabase(sql) != null);
            byte[] body = sql.getBytes(StandardCharsets.UTF_8);
            Buf req = new Buf();
            req.u8(1).u8(level).u32(body.length).raw(body);
            Object res;
            try {
                res = roundtrip(req.toBytes());
            } catch (RuntimeException e) {
                if (nowhere) markBroken();   // see ensureLive: the USE did not decide
                throw ended(ends, e);
            }
            if (ends != 0) noted = false;
            noteStatement(sql);
            return res;
        }

        /**
         * Stream a result set: rows arrive a chunk at a time instead of the
         * whole set being materialised. For exports and large scans. The
         * same as {@link #stream(String, Object...)} with no parameters.
         */
        public RowStream stream(String sql) {
            return stream(sql, (Object[]) null);
        }

        /**
         * Stream a result set: rows arrive a chunk at a time instead of the
         * whole set being materialised. For exports and large scans.
         *
         * <pre>{@code
         * try (Skaidb.RowStream s = conn.stream(
         *         "SELECT id, ts FROM events WHERE ts >= ? AND kind = ?", since, "click")) {
         *     while (s.next()) System.out.println(s.getObject(0));
         * }
         * }</pre>
         *
         * <p>{@code params} bind the statement's {@code ?} placeholders in
         * order, typed: any value {@link Query#setObject} takes. They travel
         * with the statement in {@code OP_QUERY_STREAM_PARAMS}, which needs a
         * server ≥ 0.330 (an older one is refused with {@code server does not
         * support parameterised streaming}), and bind exactly as a prepared
         * statement's do, so the statement must be a kind the server prepares
         * (not DDL or a session statement). Without parameters the request is
         * {@code OP_QUERY_STREAM}, which every server knows — except for a
         * {@code SET CONSISTENCY} statement, which a server takes only as an
         * ordinary statement and which is sent as one. An {@code Object[]}
         * passed alone is the parameter list; bind an array value as a
         * {@code List}.
         *
         * <p>The connection is busy for the whole stream: any other statement on
         * it throws until the stream ends or is closed, and {@link #isUsable}
         * reports false so a {@link Pool} will not lend it out meanwhile.
         * Always close the stream (try-with-resources above) — Java collects
         * the object but cannot drain the socket for you.
         */
        public synchronized RowStream stream(String sql, Object... params) {
            if (closed) throw new SkaidbException("connection is closed");
            turn();
            requireIdle();
            boolean bound = params != null && params.length > 0;
            if (bound && params.length > 0xffff)
                throw new SkaidbException("too many parameters: " + params.length + " (at most 65535)");
            if (!bound) {
                // A consistency override is state of the session that a
                // server takes as an ordinary statement only: sent with the
                // stream opcode it is refused. It has nothing to stream, so
                // it goes out as the statement it is.
                String[] set = sessionSetting(sql);
                if (set != null && set[0].equals("consistency")) {
                    Object answer = run(sql, true);
                    if (answer instanceof ResultSet) return new RowStream(this, (ResultSet) answer);
                    return new RowStream(this, new String[0], false, (Long) answer);
                }
            }
            byte[] body = sql.getBytes(StandardCharsets.UTF_8);
            Buf req = new Buf();
            if (bound) {
                // OP_QUERY_STREAM_PARAMS: the SQL, then the parameter vector
                // OP_EXECUTE carries. Encoded before anything is sent, so a
                // value that cannot be bound leaves the wire untouched.
                req.u8(9).u8(consistency).u32(body.length).raw(body).u16(params.length);
                for (Object p : params) {
                    byte[] v = encodeValue(p);
                    req.u32(v.length).raw(v);
                }
            } else {
                // OP_QUERY_STREAM, byte for byte what every server knows.
                req.u8(5).u8(consistency).u32(body.length).raw(body);
            }
            // As in run(): a COMMIT or ROLLBACK sent this way ends the
            // application's transaction just the same.
            int ends = bound ? 0 : ending(sql);
            if (ends != 0) look();
            if (ends != 0 && broken) return new RowStream(this, new String[0], false, endLost(ends));
            boolean nowhere = ensureLive(!bound && usedDatabase(sql) != null);
            try {
                long started = System.nanoTime();
                writeFrame(req.toBytes());
                Reader r = new Reader(readFrame());
                observeRoundTrip(System.nanoTime() - started);
                int tag = r.u8();
                if (ends != 0) noted = false;   // answered: over, whatever the answer
                if (tag == 3) {
                    String msg = r.text();
                    if (nowhere) markBroken();   // see ensureLive: the USE did not decide
                    if (msg.contains("unknown opcode")) {
                        throw new SkaidbException("server does not support "
                            + (bound ? "parameterised streaming (skaidb >= 0.330)" : "streaming") + ": " + msg);
                    }
                    throw serverError(msg);
                }
                if (tag != 1 && tag != 2 && tag != 5 && tag != 8) {
                    // The server answered a stream request with something a
                    // stream cannot start with; whatever follows is not ours
                    // to interpret, so do not reuse this socket.
                    markBroken();
                    throw new SkaidbException("unexpected response tag " + tag + " to stream request");
                }
                noteStatement(sql);
                // Mutation/Ddl: one frame and the exchange is over, so the
                // wire stays free and the stream owns nothing.
                if (tag == 1) return new RowStream(this, new String[0], false, r.u64());
                if (tag == 2) return new RowStream(this, new String[0], false, -1L);
                // ResultSets: a CALL whose body EMITted is answered with every
                // set in ONE frame, streamed or not — the frame the buffered
                // path receives, decoded by the same code. The exchange is
                // over, so this stream too owns nothing; nextResultSet()
                // walks the sets.
                if (tag == 8) return new RowStream(this, readResultSets(r));
                int ncols = r.u32();
                String[] cols = new String[ncols];
                for (int i = 0; i < ncols; i++) cols[i] = r.text();
                streaming = true;      // released by RowStream: RowsEnd, Error or close()
                RowStream rows = new RowStream(this, cols, true, -1L);
                openStream = rows;
                return rows;
            } catch (IOException e) {
                // Half a request may be on the wire, or half a header off it.
                markBroken(e);
                observeFailure();
                throw ended(ends, new SkaidbException("stream failed: " + reason(e), e));
            }
        }

        /** Read one frame; RowStream uses this to pull chunks. */
        Reader nextFrame() { return new Reader(nextFramePayload()); }

        /**
         * Raw frame bytes, so a drain can budget by size without decoding.
         * Not synchronized: the streaming thread blocks here for as long as
         * the server takes, and holding the monitor across that would turn
         * requireIdle()'s clear error into an invisible wait.
         */
        byte[] nextFramePayload() {
            try {
                return readFrame();
            } catch (IOException e) {
                markBroken(e);   // socket gone; the next statement re-dials
                observeFailure();
                throw new SkaidbException("stream read failed: " + reason(e), e);
            }
        }

        /**
         * The transport died, or — called by RowStream — nobody can say any
         * more where the next frame starts. The connection then fails
         * isUsable() — so a Pool drops it rather than handing the desync to
         * the next borrower — and ensureLive re-dials before the next
         * statement instead of reading leftover stream frames as that
         * statement's answer.
         *
         * <p>The socket is closed here and now, not at that next statement
         * or at close(): the server drops a session with its socket, so a
         * transaction left open on this one — and the rows it holds — ends
         * with the failure instead of outliving it for as long as the
         * application leaves the connection alone. Takes no lock: a stream's
         * reader gets here without the connection's monitor.
         */
        void markBroken() {
            broken = true;
            closeSocket();
        }

        /** {@link #markBroken()} for an I/O failure; the one that broke the connection is kept. */
        private void markBroken(IOException failure) {
            if (!broken) lost = failure;
            markBroken();
        }

        /** Give the wire back; the connection accepts statements again. */
        void endStream() {
            openStream = null;
            streaming = false;
        }

        /**
         * Prepare `sql` on the SERVER and return {statementId, paramCount}.
         * Cached per connection, because a prepared id is only meaningful on
         * the connection that created it. The id is good until this
         * connection's monitor is released: the next prepare may let the
         * statement go, and a re-dial forgets them all — so a caller holds
         * the monitor from here to the execute (see Query.exec).
         */
        synchronized long[] prepareServer(String sql) {
            turn();
            requireIdle();
            // Before the cache is consulted: a reconnect empties it, so a
            // stale id from the dead socket can never be handed out.
            ensureLive(false);
            long[] hit = prepared.get(sql);
            if (hit != null) return hit;
            byte[] body = sql.getBytes(StandardCharsets.UTF_8);
            Buf req = new Buf();
            req.u8(2).u32(body.length).raw(body);
            if (closed) throw new SkaidbException("connection is closed");
            try {
                // Room first: the least recently used statement leaves the
                // cache and OP_CLOSE gives its slot on the server back, so
                // the server's table never fills. (What a server that does
                // not know OP_CLOSE answers changes nothing here.)
                if (prepared.size() >= PREPARED_MAX) {
                    java.util.Iterator<long[]> eldest = prepared.values().iterator();
                    long id = eldest.next()[0];
                    eldest.remove();
                    writeFrame(new Buf().u8(4).u32((int) id).toBytes());
                    readFrame();
                }
                long started = System.nanoTime();
                writeFrame(req.toBytes());
                Reader r = new Reader(readFrame());
                observeRoundTrip(System.nanoTime() - started);
                int tag = r.u8();
                if (tag == 4) {                      // Prepared
                    long id = r.u32() & 0xffffffffL;
                    int nparams = r.u16();
                    long[] v = new long[] { id, nparams };
                    prepared.put(sql, v);
                    return v;
                }
                if (tag == 3) {
                    String refusal = r.text();
                    // The server's table is full all the same: a statement
                    // error. The text fallback is for a statement KIND the
                    // server does not prepare; taken here it would send the
                    // values as literals, which types them differently — a
                    // timestamp as a number, bytes as a string.
                    if (refusal.startsWith(TOO_MANY_PREPARED)) throw serverError(refusal);
                    throw new Unpreparable(refusal);
                }
                throw new SkaidbException("unexpected prepare response tag " + tag);
            } catch (IOException e) {
                // As in roundtrip: the wire position is unknown, so the next
                // statement re-dials instead of reusing this socket.
                markBroken(e);
                observeFailure();
                throw new SkaidbException("prepare failed: " + reason(e), e);
            }
        }

        /** Execute a prepared statement with TYPED parameters. */
        synchronized Object execPrepared(long stmtId, Object[] params) {
            return execPrepared(stmtId, params, consistency);
        }

        /** {@link #execPrepared(long, Object[])} at an explicit level. */
        synchronized Object execPrepared(long stmtId, Object[] params, int level) {
            Buf req = new Buf();
            req.u8(3).u8(level).u32((int) stmtId).u16(params.length);
            for (Object p : params) {
                byte[] v = encodeValue(p);
                req.u32(v.length).raw(v);
            }
            return roundtrip(req.toBytes());
        }

        /** Execute a prepared statement once per row, in ONE round-trip. */
        synchronized Object execBatch(long stmtId, java.util.List<Object[]> rows) {
            return execBatch(stmtId, rows, consistency);
        }

        /** {@link #execBatch(long, java.util.List)} at an explicit level. */
        synchronized Object execBatch(long stmtId, java.util.List<Object[]> rows, int level) {
            Buf req = new Buf();
            req.u8(7).u8(level).u32((int) stmtId).u32(rows.size());
            for (Object[] params : rows) {
                req.u16(params.length);
                for (Object p : params) {
                    byte[] v = encodeValue(p);
                    req.u32(v.length).raw(v);
                }
            }
            return roundtrip(req.toBytes());
        }

        private Object roundtrip(byte[] request) {
            if (closed) throw new SkaidbException("connection is closed");
            // Every non-streaming statement funnels through here, so this is
            // the one place the busy-wire check has to hold.
            requireIdle();
            try {
                long started = System.nanoTime();
                writeFrame(request);

                Reader r = new Reader(readFrame());
                observeRoundTrip(System.nanoTime() - started);
                int tag = r.u8();
                if (tag == 0) {            // Rows
                    return readRows(r);
                } else if (tag == 8) {     // ResultSets: a CALL whose body EMITted
                    return readResultSets(r);
                } else if (tag == 1) {     // Mutation
                    return r.u64();
                } else if (tag == 2) {     // Ddl
                    return -1L;
                } else if (tag == 3) {     // Error
                    throw serverError(r.text());
                }
                throw new SkaidbException("unknown response tag " + tag);
            } catch (IOException e) {
                // The statement may already have executed, so it is NOT
                // retried here — an ambiguous write must never be repeated
                // silently. The connection is marked broken; the next
                // statement re-dials through ensureLive.
                markBroken(e);
                observeFailure();
                throw new SkaidbException("query failed: " + reason(e), e);
            }
        }

        /** A Rows body (§3.2), also one set of ResultSets; {@code r} sits just past the tag. */
        private static ResultSet readRows(Reader r) {
            int ncols = r.u32();
            String[] cols = new String[ncols];
            for (int i = 0; i < ncols; i++) cols[i] = r.text();
            int nrows = r.u32();
            List<Object[]> data = new ArrayList<>(nrows);
            for (int i = 0; i < nrows; i++) {
                int ncells = r.u32();
                Object[] row = new Object[ncells];
                for (int j = 0; j < ncells; j++) row[j] = decodeValue(new Reader(r.blob()));
                data.add(row);
            }
            return new ResultSet(cols, data);
        }

        /**
         * A ResultSets body (§3.2: a CALL whose body EMITted), {@code r} just
         * past the tag: the first set, with the rest behind {@link
         * ResultSet#nextResultSet}. The buffered path and a stream request
         * both receive this frame, and both decode it here.
         */
        private static ResultSet readResultSets(Reader r) {
            int nsets = r.u32();
            List<ResultSet> sets = new ArrayList<>(nsets);
            for (int s = 0; s < nsets; s++) sets.add(readRows(r));
            if (sets.isEmpty()) return new ResultSet(new String[0], new ArrayList<>());
            ResultSet first = sets.get(0);
            first.more = new ArrayList<>(sets.subList(1, sets.size()));
            return first;
        }

        /**
         * Re-dial if the transport died since the last statement, BEFORE
         * anything is prepared on it — unless the statement belongs to a
         * transaction whose connection that was, the {@link #transaction}
         * helper's or one the application opened with a {@code BEGIN} of
         * its own: it is refused.
         *
         * The prepared-statement cache MUST be cleared: an id is only valid on
         * the connection that created it, so carrying one across a reconnect
         * would execute a different statement (or fail obscurely).
         *
         * <p>{@code use} says the statement is a USE the driver can read.
         * A re-dial for it does not enter the session database first: the
         * USE is leaving that database anyway, and one that has been
         * dropped must not keep the application from saying where to go
         * instead. The session's settings are still sent, and the USE's
         * answer decides the database as usual. Returns true when it
         * re-dialled that way and the session is therefore in no database
         * until the USE is accepted — if it is not, the caller marks the
         * connection broken, so that the next statement dials again, into
         * the database the session was in, rather than run in none.
         */
        private synchronized boolean ensureLive(boolean use) {
            if (closed) throw new SkaidbException("connection is closed");
            // A connection the server closed while it sat idle is replaced
            // here, before anything is written to it, exactly as one a
            // failed write has broken — or, inside a transaction, reported.
            look();
            if (!broken) return false;
            // A transaction lives on the connection that began it (PROTOCOL.md
            // §6 rule 7): a new session has none open, so a statement of the
            // transaction sent there would be committed on its own.
            if (inTransaction || noted) throw lostInTransaction();
            lost = null;
            prepared.clear();
            closeSocket();   // already closed when it was marked broken
            // Cleared before dialling: the dial sends its own statements —
            // the USE, the session's settings — on the new socket.
            broken = false;
            reconnects++;
            try {
                // Seed failover + handshake + USE, as at connect. Pooled: in
                // the pool's order, usable members first and the one this
                // connection just lost last.
                Pool owner = pool;
                dial(owner == null ? null : owner.dialOrder(connectedEp), !use);
            } catch (RuntimeException e) {
                markBroken();   // still down; the next statement retries
                throw e;
            }
            return use && !database.isEmpty();
        }
    }

    /**
     * A streamed result set: holds one chunk, not the whole result. Obtained
     * from {@link Connection#stream(String, Object...)}; it owns the
     * connection until the last frame is read or {@link #close} runs — no
     * other statement may use that connection meanwhile. A reply the server
     * sends in one frame instead (see {@link #isStreamed}) owns nothing. Not
     * thread-safe: one stream, one reader.
     */
    public static final class RowStream implements AutoCloseable {
        /**
         * How much of an abandoned stream is worth pulling off the socket to
         * keep the connection: about 32 of the server's ~256 KB chunks. Past
         * that, re-dialling is cheaper than reading a result set the caller
         * has already walked away from.
         */
        private static final long DRAIN_BYTE_BUDGET = 8L * 1024 * 1024;

        private final Connection conn;
        private String[] columns;
        private java.util.List<Object[]> chunk = new ArrayList<>();
        private int pos = 0;
        private boolean live;            // more frames are still coming
        /** True while this stream, and not the connection, owns the wire. */
        private boolean owns;
        /** Whether the server streams the result, as opposed to one frame. */
        private final boolean streamed;
        private Object[] current;
        private final long affected;
        /** The sets after the current one, of a CALL whose body EMITted. */
        private List<ResultSet> moreSets = new ArrayList<>();

        RowStream(Connection conn, String[] columns, boolean live, long affected) {
            this.conn = conn;
            this.columns = columns;
            this.live = live;
            this.streamed = live;
            this.affected = affected;
            // A non-row statement answered in one frame owns nothing: the
            // connection was never marked busy for it.
            this.owns = live;
        }

        /**
         * The result sets of a CALL whose body EMITted, every one already
         * here: the first set current, owning nothing.
         */
        RowStream(Connection conn, ResultSet sets) {
            this(conn, sets.columns, false, -1L);
            this.chunk = sets.rows;
            this.moreSets = sets.more;
        }

        public String[] getColumnNames() { return columns.clone(); }

        /**
         * The affected-row count when the streamed statement was a mutation
         * (it then has no columns and no rows); -1 for rows and for DDL.
         */
        public long getAffected() { return affected; }

        /**
         * Whether the server streams this result: its rows arrive a chunk at
         * a time and the stream owns the connection until the last one is
         * read or {@link #close} runs. False when the server answered in one
         * frame — a statement without rows, or the result sets of a {@code
         * CALL} whose procedure body {@code EMIT}s them (see {@link
         * #nextResultSet}) — so the whole reply is already here and the
         * connection was never held.
         */
        public boolean isStreamed() { return streamed; }

        /**
         * Advance to the next result set of a multi-set reply, as {@link
         * ResultSet#nextResultSet} does: a {@code CALL} whose procedure body
         * {@code EMIT}s result sets is answered with all of them in one
         * frame, even to a stream request. The stream then describes that
         * set ({@link #getColumnNames}, {@link #next}, {@link #getObject}).
         * False when there is no further set — always, for a streamed result.
         */
        public boolean nextResultSet() {
            if (moreSets.isEmpty()) return false;
            ResultSet n = moreSets.remove(0);
            columns = n.columns;
            chunk = n.rows;
            pos = 0;
            current = null;
            return true;
        }

        /** Advance to the next row; false once the stream is exhausted. */
        public boolean next() {
            while (pos >= chunk.size()) {
                if (!live) return false;
                Reader r;
                try {
                    r = conn.nextFrame();
                } catch (RuntimeException e) {
                    // The transport died mid-stream: nothing more is coming
                    // and the wire position is unknowable.
                    release(true);
                    throw e;
                }
                int tag = r.u8();
                if (tag == 6) {                    // RowsChunk
                    int n = r.u32();
                    java.util.List<Object[]> rows = new ArrayList<>(n);
                    for (int i = 0; i < n; i++) {
                        int ncells = r.u32();
                        Object[] row = new Object[ncells];
                        for (int j = 0; j < ncells; j++) row[j] = decodeValue(new Reader(r.blob()));
                        rows.add(row);
                    }
                    chunk = rows;
                    pos = 0;
                } else if (tag == 7) {             // RowsEnd
                    // The exchange is over and the wire sits at a request
                    // boundary, so release it now rather than at close():
                    // a caller that reads to the end and never closes still
                    // gets a connection it can go on using.
                    release(false);
                    return false;
                } else if (tag == 3) {             // failed partway; rows so far are valid
                    release(false);                // Error ends the stream too
                    throw serverError(r.text());
                } else {
                    release(true);
                    throw new SkaidbException("unexpected frame tag " + tag + " in stream");
                }
            }
            current = chunk.get(pos++);
            return true;
        }

        public Object getObject(int i) { return current[i]; }

        public Object getObject(String name) {
            for (int i = 0; i < columns.length; i++) {
                if (columns[i].equals(name)) return current[i];
            }
            throw new SkaidbException("no such column: " + name);
        }

        /**
         * Hand the connection back, draining whatever the server is still
         * sending so the socket is left at a request boundary. Abandoning a
         * stream early — breaking out of the loop, or throwing — is the usual
         * way to get here, since this is what try-with-resources calls.
         *
         * <p>If the remainder exceeds {@link #DRAIN_BYTE_BUDGET}, or the
         * drain itself fails, the connection is marked broken instead: it
         * then fails {@link Connection#isUsable}, so a {@link Pool} discards
         * it, and a directly held connection re-dials on its next statement
         * rather than reading this stream's leftovers as that statement's
         * answer. Either way no desynced connection is handed on. Idempotent.
         */
        @Override public void close() {
            if (!owns) return;
            release(!drain());
        }

        /**
         * Read and discard the rest of the stream. False when it could not be
         * finished, i.e. when the caller must not reuse the connection.
         */
        private boolean drain() {
            long budget = DRAIN_BYTE_BUDGET;
            while (live) {
                byte[] frame;
                try {
                    frame = conn.nextFramePayload();
                } catch (RuntimeException e) {
                    // close() must not throw over a stream the caller has
                    // already abandoned; the false answer poisons instead.
                    return false;
                }
                // Only the tag is needed, so the chunk is never decoded.
                int tag = frame.length == 0 ? -1 : frame[0] & 0xff;
                if (tag == 7 || tag == 3) return true;   // RowsEnd / Error: done
                if (tag != 6) return false;              // not a stream frame
                budget -= frame.length;
                if (budget <= 0) return false;
            }
            return true;
        }

        /**
         * Release the wire exactly once, whatever ended the stream. {@code
         * poison} says the position is no longer trustworthy, which must
         * outlive this stream — hence marking the connection, not just
         * dropping it.
         */
        private void release(boolean poison) {
            live = false;
            if (!owns) return;
            owns = false;
            if (poison) conn.markBroken();
            conn.endStream();
        }
    }

    // ---- Query (prepared statement) ---------------------------------------

    public static final class Query implements AutoCloseable {
        private final Connection conn;
        private final String sql;
        private final Object[] params;

        /** -1 = inherit the connection's level (see {@link #setConsistency}). */
        private int level = -1;

        Query(Connection conn, String sql) {
            this.conn = conn;
            this.sql = sql;
            this.params = new Object[countPlaceholders(sql)];
        }

        /**
         * Run THIS statement at `level` ({@code CONSISTENCY_ONE|QUORUM|ALL}),
         * leaving the connection's own level untouched — the per-statement
         * control {@link Connection#setConsistency} cannot give you, since
         * that field is shared by every thread using the connection.
         */
        public Query setConsistency(int level) {
            if (level < 0 || level > 2) throw new SkaidbException("bad consistency " + level);
            this.level = level;
            return this;
        }

        /** The level this statement should run at. */
        private int level() {
            return level < 0 ? conn.consistency : level;
        }

        // JDBC-style 1-based parameter setters (all funnel through setObject).
        public Query setInt(int i, int v)        { return setObject(i, (long) v); }
        public Query setLong(int i, long v)      { return setObject(i, v); }
        public Query setDouble(int i, double v)  { return setObject(i, v); }
        public Query setBoolean(int i, boolean v){ return setObject(i, v); }
        public Query setString(int i, String v)  { return setObject(i, v); }
        public Query setNull(int i)              { return setObject(i, null); }

        public Query setObject(int i, Object v) {
            if (i < 1 || i > params.length)
                throw new SkaidbException("parameter index " + i + " out of range 1.." + params.length);
            params[i - 1] = v;
            return this;
        }

        public ResultSet executeQuery() {
            Object res = exec();
            if (res instanceof ResultSet) return (ResultSet) res;
            return new ResultSet(new String[0], new ArrayList<>()); // mutation/ddl: empty set
        }

        /**
         * Run via a SERVER-side prepared statement, so parameters travel as
         * typed values — the only way to send an array or a document, which
         * have no SQL literal form. Statement kinds the server refuses to
         * prepare (DDL, session statements) fall back to client-side text
         * binding, which is why `bind` still exists.
         */
        private Object exec() {
            if (params.length == 0) return conn.run(sql, true, level());
            try {
                // One hold of the connection for the prepare and the
                // execute: the id is the server's only on the socket that
                // issued it and only while the statement keeps its place in
                // the connection's cache, and under the monitor neither a
                // re-dial nor another thread's prepare can come in between.
                synchronized (conn) {
                    long[] p = conn.prepareServer(sql);
                    if (p[1] != params.length)
                        throw new SkaidbException(
                            "statement expects " + p[1] + " parameters, got " + params.length);
                    Object res = conn.execPrepared(p[0], params, level());
                    conn.noteStatement(conn.withValues(sql, params));
                    return res;
                }
            } catch (Unpreparable e) {
                return conn.run(bind(sql, params), true, level());
            }
        }

        /**
         * Execute this statement once per row in ONE round-trip. Each row
         * autocommits on its own: if one fails the server names it and
         * earlier rows stay applied, so make the statement idempotent.
         * Returns the total affected row count.
         */
        public long executeBatch(java.util.List<Object[]> rows) {
            if (rows.isEmpty()) return 0L;
            // The prepare and the batch under one hold of the connection, as in exec().
            synchronized (conn) {
                long[] p;
                try {
                    p = conn.prepareServer(sql);
                } catch (Unpreparable e) {
                    // A statement kind the server will not prepare (DDL, session
                    // statements): run the rows one by one with client-side
                    // binding, as a single execution would.
                    long total = 0;
                    for (Object[] r : rows) {
                        if (r.length != params.length)
                            throw new SkaidbException(
                                "batch row expects " + params.length + " parameters, got " + r.length);
                        Object res = conn.run(bind(sql, r), true, level());
                        if (res instanceof Long && (Long) res > 0) total += (Long) res;
                    }
                    return total;
                }
                for (Object[] r : rows) {
                    if (r.length != p[1])
                        throw new SkaidbException(
                            "batch row expects " + p[1] + " parameters, got " + r.length);
                }
                Object res = conn.execBatch(p[0], rows, level());
                conn.noteStatement(conn.withValues(sql, rows.get(rows.size() - 1)));
                return res instanceof Long ? (Long) res : 0L;
            }
        }

        public long executeUpdate() {
            Object res = exec();
            return (res instanceof Long) ? (Long) res : 0L;
        }

        /**
         * Run the statement and report whichever kind of answer it produced:
         * rows, an affected count, or neither (DDL). The general form of
         * {@link #executeQuery} / {@link #executeUpdate} for callers that do
         * not know the statement kind in advance.
         */
        public Result execute() {
            Object res = exec();
            if (res instanceof ResultSet) return new Result((ResultSet) res, -1L);
            return new Result(null, (Long) res);
        }

        /** The number of {@code ?} placeholders (outside string literals). */
        public int getParameterCount() { return params.length; }

        @Override public void close() {}
    }

    // ---- Result -----------------------------------------------------------

    /** What {@link Query#execute()} produced: rows, an affected count, or DDL. */
    public static final class Result {
        private final ResultSet rows;
        private final long affected;

        Result(ResultSet rows, long affected) {
            this.rows = rows;
            this.affected = affected;
        }

        /** True when the statement returned a result set. */
        public boolean hasRows() { return rows != null; }
        /** The result set, or null when the statement returned none. */
        public ResultSet getResultSet() { return rows; }
        /** The affected-row count of a mutation; -1 for rows and for DDL. */
        public long getAffected() { return affected; }
        /** True for a statement that returned neither rows nor a count (DDL, session statements). */
        public boolean isDdl() { return rows == null && affected < 0; }
    }

    // ---- ResultSet --------------------------------------------------------

    public static final class ResultSet {
        private String[] columns;
        private List<Object[]> rows;
        private int pos = -1;
        /** Further result sets of a multi-set reply (a CALL whose body EMITted). */
        List<ResultSet> more = new ArrayList<>();

        ResultSet(String[] columns, List<Object[]> rows) {
            this.columns = columns;
            this.rows = rows;
        }

        /** Advance to the next result set of a multi-set reply; false when there is none. */
        public boolean nextResultSet() {
            if (more.isEmpty()) return false;
            ResultSet n = more.remove(0);
            this.columns = n.columns;
            this.rows = n.rows;
            this.pos = -1;
            return true;
        }

        public boolean next() { return ++pos < rows.size(); }
        public int getRowCount() { return rows.size(); }
        public String[] getColumnNames() { return columns.clone(); }

        public Object getObject(int col) { return rows.get(pos)[col - 1]; } // 1-based
        public Object getObject(String name) { return rows.get(pos)[colIndex(name)]; }

        public String getString(String name)  { Object v = getObject(name); return v == null ? null : String.valueOf(v); }
        public int getInt(String name)         { return ((Number) req(name)).intValue(); }
        public long getLong(String name)       { return ((Number) req(name)).longValue(); }
        public double getDouble(String name)   { return ((Number) req(name)).doubleValue(); }
        public boolean getBoolean(String name) { return (Boolean) req(name); }
        public boolean isNull(String name)     { return getObject(name) == null; }

        public String getString(int col)  { Object v = getObject(col); return v == null ? null : String.valueOf(v); }
        public int getInt(int col)         { return ((Number) getObject(col)).intValue(); }
        public long getLong(int col)       { return ((Number) getObject(col)).longValue(); }
        public double getDouble(int col)   { return ((Number) getObject(col)).doubleValue(); }
        public boolean getBoolean(int col) { return (Boolean) getObject(col); }

        private Object req(String name) {
            Object v = getObject(name);
            if (v == null) throw new SkaidbException("column " + name + " is NULL");
            return v;
        }

        private int colIndex(String name) {
            for (int i = 0; i < columns.length; i++) if (columns[i].equals(name)) return i;
            throw new SkaidbException("no such column: " + name);
        }
    }

    // ---- value decoding (§4) ----------------------------------------------

    static Object decodeValue(Reader r) {
        int tag = r.u8();
        switch (tag) {
            case 0:  return null;
            case 1:  return r.u8() != 0;
            case 2:  return r.i64();
            case 3:  return Double.longBitsToDouble(r.i64());
            case 4: {                                  // Decimal -> BigDecimal
                BigInteger mant = signedLE(r.take(16));
                int scale = r.u32();
                return new BigDecimal(mant, scale);
            }
            case 5:  return r.text();
            case 6:  return r.blob();                  // Bytes -> byte[]
            case 7: {                                  // Uuid
                byte[] b = r.take(16);
                long hi = 0, lo = 0;
                for (int i = 0; i < 8; i++) hi = (hi << 8) | (b[i] & 0xff);
                for (int i = 8; i < 16; i++) lo = (lo << 8) | (b[i] & 0xff);
                return new UUID(hi, lo);
            }
            case 8:  return Instant.ofEpochMilli(r.i64());   // Timestamp
            case 9: {                                  // Array -> List
                int n = r.u32();
                List<Object> list = new ArrayList<>(n);
                for (int i = 0; i < n; i++) list.add(decodeValue(r));
                return list;
            }
            case 10: {                                 // Document -> ordered Map
                int n = r.u32();
                Map<String, Object> m = new LinkedHashMap<>();
                for (int i = 0; i < n; i++) { String k = r.text(); m.put(k, decodeValue(r)); }
                return m;
            }
            default: throw new SkaidbException("unknown value tag " + tag);
        }
    }

    private static BigInteger signedLE(byte[] le) {
        byte[] be = new byte[le.length];
        for (int i = 0; i < le.length; i++) be[i] = le[le.length - 1 - i];
        return new BigInteger(be); // two's-complement big-endian
    }

    // ---- client-side parameter binding (§5) -------------------------------

    static int countPlaceholders(String sql) {
        int n = 0;
        boolean inStr = false;
        for (int i = 0; i < sql.length(); i++) {
            char c = sql.charAt(i);
            if (inStr) {
                if (c == '\'') {
                    if (i + 1 < sql.length() && sql.charAt(i + 1) == '\'') { i++; } else inStr = false;
                }
            } else if (c == '\'') {
                inStr = true;
            } else if (c == '?') {
                n++;
            }
        }
        return n;
    }

    static String bind(String sql, Object[] params) {
        if (params.length == 0) return sql;
        StringBuilder b = new StringBuilder(sql.length() + 16);
        boolean inStr = false;
        int idx = 0;
        for (int i = 0; i < sql.length(); i++) {
            char c = sql.charAt(i);
            if (inStr) {
                b.append(c);
                if (c == '\'') {
                    if (i + 1 < sql.length() && sql.charAt(i + 1) == '\'') { b.append('\''); i++; }
                    else inStr = false;
                }
                continue;
            }
            if (c == '\'') { inStr = true; b.append(c); continue; }
            if (c == '?') {
                if (idx >= params.length) throw new SkaidbException("more placeholders than parameters");
                b.append(quote(params[idx++]));
                continue;
            }
            b.append(c);
        }
        return b.toString();
    }

    static String quote(Object v) {
        if (v == null) return "NULL";
        if (v instanceof Boolean) return ((Boolean) v) ? "TRUE" : "FALSE";
        if (v instanceof Float || v instanceof Double) {
            double d = ((Number) v).doubleValue();
            if (Double.isNaN(d) || Double.isInfinite(d)) throw new SkaidbException("cannot bind NaN/Infinity");
            return Double.toString(d);
        }
        if (v instanceof Number) return v.toString();
        if (v instanceof byte[]) return "'" + hex((byte[]) v) + "'";
        if (v instanceof Instant) return Long.toString(((Instant) v).toEpochMilli());
        // Collections and maps are REFUSED rather than stringified. The wire
        // has no client-side literal for an Array or a Document, so the old
        // catch-all turned setObject(i, List.of(1, 2)) into the string
        // '[1, 2]' and stored that — a silent wrong write, the worst kind of
        // failure. Build the value in SQL, or use the REST /insert endpoint,
        // which accepts arbitrary JSON rows.
        if (v instanceof java.util.Collection || v instanceof java.util.Map || v.getClass().isArray()) {
            // Reached only on the client-side fallback path (a statement the
            // server refuses to prepare). Typed binding carries these fine;
            // an interpolated literal cannot represent them, and stringifying
            // would silently store the wrong value.
            String kind = v instanceof java.util.Map ? "a map"
                        : v instanceof java.util.Collection ? "a collection" : "an array";
            throw new SkaidbException(
                "cannot bind " + kind + " into a statement the server will not prepare: "
                    + "skaidb has no literal form for arrays/documents.");
        }
        // strings, UUID, anything else -> quoted string with '' escaping
        return "'" + v.toString().replace("'", "''") + "'";
    }

    // ---- crypto + small helpers -------------------------------------------

    /** The SCRAM auth message (PROTOCOL.md §2.1): the five fields joined by NUL. */
    static byte[] scramAuthMessage(String user, String clientNonce, String serverNonce,
                                   byte[] salt, int iterations) {
        return String.join("\0", user, clientNonce, serverNonce, hex(salt), Integer.toString(iterations))
            .getBytes(StandardCharsets.UTF_8);
    }

    /** PBKDF2-HMAC-SHA-256 of the UTF-8 password, 32 bytes. */
    static byte[] scramSaltedPassword(String password, byte[] salt, int iterations) {
        return pbkdf2(password.getBytes(StandardCharsets.UTF_8), salt, iterations, 32);
    }

    /** {client proof, expected server signature} for a salted password and auth message. */
    static byte[][] scramProof(byte[] salted, byte[] authMessage) {
        byte[] clientKey = hmac(salted, "Client Key".getBytes(StandardCharsets.UTF_8));
        byte[] clientSig = hmac(sha256(clientKey), authMessage);
        byte[] proof = new byte[32];
        for (int i = 0; i < 32; i++) proof[i] = (byte) (clientKey[i] ^ clientSig[i]);
        byte[] serverKey = hmac(salted, "Server Key".getBytes(StandardCharsets.UTF_8));
        return new byte[][] { proof, hmac(serverKey, authMessage) };
    }

    /** AuthStart for mechanism EXTERNAL: the user (may be empty), an empty nonce, mechanism byte 2. */
    static byte[] externalAuthStart(String user) {
        return new Buf().u8(10).str(user == null ? "" : user).str("").u8(2).toBytes();
    }

    /** A KeyManager presenting the PEM certificate chain with its PEM private key. */
    static javax.net.ssl.KeyManager[] clientKeyManagers(String certPath, String keyPath)
            throws IOException, java.security.GeneralSecurityException {
        java.security.cert.Certificate[] chain;
        try (java.io.InputStream fin = java.nio.file.Files.newInputStream(java.nio.file.Paths.get(certPath))) {
            chain = java.security.cert.CertificateFactory.getInstance("X.509")
                .generateCertificates(fin).toArray(new java.security.cert.Certificate[0]);
        }
        if (chain.length == 0) throw new SkaidbException("no certificate found in tls_client_cert " + certPath);
        java.security.PrivateKey key = loadPrivateKey(keyPath);
        java.security.KeyStore ks = java.security.KeyStore.getInstance("PKCS12");
        ks.load(null, null);
        char[] pw = "skaidb-client".toCharArray();   // in-memory only; some JDKs refuse an empty one
        ks.setKeyEntry("client", key, pw, chain);
        javax.net.ssl.KeyManagerFactory kmf = javax.net.ssl.KeyManagerFactory
            .getInstance(javax.net.ssl.KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(ks, pw);
        return kmf.getKeyManagers();
    }

    /**
     * An unencrypted PEM private key: PKCS#8 ({@code BEGIN PRIVATE KEY}; RSA,
     * EC or Ed25519/Ed448 where the JDK has it) or PKCS#1 RSA ({@code BEGIN
     * RSA PRIVATE KEY}, wrapped into PKCS#8 here).
     */
    static java.security.PrivateKey loadPrivateKey(String path)
            throws IOException, java.security.GeneralSecurityException {
        String pem = new String(java.nio.file.Files.readAllBytes(java.nio.file.Paths.get(path)),
                                StandardCharsets.US_ASCII);
        java.util.regex.Matcher m = java.util.regex.Pattern
            .compile("-----BEGIN ([A-Z0-9 ]+)-----([^-]*)-----END \\1-----").matcher(pem);
        while (m.find()) {
            String kind = m.group(1);
            if (!kind.endsWith("PRIVATE KEY")) continue;
            byte[] der = java.util.Base64.getMimeDecoder().decode(m.group(2));
            if (kind.equals("PRIVATE KEY")) {
                return pkcs8Key(der);
            } else if (kind.equals("RSA PRIVATE KEY")) {
                return java.security.KeyFactory.getInstance("RSA")
                    .generatePrivate(new java.security.spec.PKCS8EncodedKeySpec(wrapPkcs1(der)));
            } else if (kind.equals("ENCRYPTED PRIVATE KEY")) {
                throw new SkaidbException("tls_client_key " + path + " is encrypted; decrypt it "
                    + "(openssl pkcs8 -topk8 -nocrypt -in key.pem -out key.pk8.pem)");
            } else {
                throw new SkaidbException("tls_client_key " + path + " holds a " + kind + "; convert it "
                    + "to PKCS#8 (openssl pkcs8 -topk8 -nocrypt -in key.pem -out key.pk8.pem)");
            }
        }
        throw new SkaidbException("no PEM private key found in tls_client_key " + path);
    }

    private static java.security.PrivateKey pkcs8Key(byte[] der) throws java.security.GeneralSecurityException {
        java.security.spec.PKCS8EncodedKeySpec spec = new java.security.spec.PKCS8EncodedKeySpec(der);
        java.security.GeneralSecurityException last = null;
        for (String alg : new String[] { "RSA", "EC", "Ed25519", "EdDSA", "Ed448", "RSASSA-PSS" }) {
            try {
                return java.security.KeyFactory.getInstance(alg).generatePrivate(spec);
            } catch (java.security.GeneralSecurityException e) {
                last = e;
            }
        }
        throw new java.security.spec.InvalidKeySpecException("unsupported private key algorithm", last);
    }

    /** PKCS#1 RSAPrivateKey -> PKCS#8 PrivateKeyInfo (version 0, rsaEncryption, NULL params). */
    private static byte[] wrapPkcs1(byte[] pkcs1) {
        byte[] algId = { 0x30, 0x0d, 0x06, 0x09, 0x2a, (byte) 0x86, 0x48, (byte) 0x86, (byte) 0xf7,
                         0x0d, 0x01, 0x01, 0x01, 0x05, 0x00 };
        byte[] version = { 0x02, 0x01, 0x00 };
        byte[] octet = derTlv(0x04, pkcs1);
        byte[] body = new byte[version.length + algId.length + octet.length];
        System.arraycopy(version, 0, body, 0, version.length);
        System.arraycopy(algId, 0, body, version.length, algId.length);
        System.arraycopy(octet, 0, body, version.length + algId.length, octet.length);
        return derTlv(0x30, body);
    }

    private static byte[] derTlv(int tag, byte[] value) {
        java.io.ByteArrayOutputStream o = new java.io.ByteArrayOutputStream();
        o.write(tag);
        int n = value.length;
        if (n < 0x80) {
            o.write(n);
        } else {
            int bytes = n > 0xffffff ? 4 : n > 0xffff ? 3 : n > 0xff ? 2 : 1;
            o.write(0x80 | bytes);
            for (int i = bytes - 1; i >= 0; i--) o.write((n >>> (8 * i)) & 0xff);
        }
        o.write(value, 0, n);
        return o.toByteArray();
    }

    private static byte[] hmac(byte[] key, byte[] msg) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            // SecretKeySpec rejects a zero-length key; the empty-password
            // (anonymous) path only needs a well-defined value the server ignores.
            mac.init(new SecretKeySpec(key.length == 0 ? new byte[1] : key, "HmacSHA256"));
            return mac.doFinal(msg);
        } catch (Exception e) {
            throw new SkaidbException("hmac failed: " + e.getMessage(), e);
        }
    }

    private static byte[] sha256(byte[] data) {
        try { return MessageDigest.getInstance("SHA-256").digest(data); }
        catch (Exception e) { throw new SkaidbException("sha256 failed", e); }
    }

    // PBKDF2-HMAC-SHA256 (hand-rolled to avoid empty-password provider quirks).
    private static byte[] pbkdf2(byte[] password, byte[] salt, int iterations, int dkLen) {
        int hLen = 32;
        int blocks = (dkLen + hLen - 1) / hLen;
        byte[] out = new byte[blocks * hLen];
        byte[] key = password.length == 0 ? new byte[0] : password;
        for (int block = 1; block <= blocks; block++) {
            byte[] in = new byte[salt.length + 4];
            System.arraycopy(salt, 0, in, 0, salt.length);
            in[salt.length] = (byte) (block >>> 24);
            in[salt.length + 1] = (byte) (block >>> 16);
            in[salt.length + 2] = (byte) (block >>> 8);
            in[salt.length + 3] = (byte) block;
            byte[] u = hmac(key, in);
            byte[] t = u.clone();
            for (int i = 1; i < iterations; i++) {
                u = hmac(key, u);
                for (int j = 0; j < t.length; j++) t[j] ^= u[j];
            }
            System.arraycopy(t, 0, out, (block - 1) * hLen, hLen);
        }
        byte[] dk = new byte[dkLen];
        System.arraycopy(out, 0, dk, 0, dkLen);
        return dk;
    }

    private static String hex(byte[] b) {
        StringBuilder sb = new StringBuilder(b.length * 2);
        for (byte x : b) sb.append(Character.forDigit((x >> 4) & 0xf, 16)).append(Character.forDigit(x & 0xf, 16));
        return sb.toString();
    }

    // ---- little binary helpers --------------------------------------------

    /**
     * The server refuses to prepare some statement kinds (DDL, session
     * statements). That is not an error — the caller falls back to
     * client-side text binding, exactly as the Python driver does.
     */
    static final class Unpreparable extends RuntimeException {
        private static final long serialVersionUID = 1L;
        Unpreparable(String m) { super(m); }
    }

    /**
     * Encode a Java value as a TYPED skaidb value (tag + payload) — the
     * inverse of decodeValue. This is what prepared binding buys: arrays and
     * nested documents have no SQL literal form, so they can only travel as
     * typed values, never as interpolated text.
     */
    static byte[] encodeValue(Object v) {
        Buf o = new Buf();
        encodeInto(v, o);
        return o.toBytes();
    }

    private static void encodeInto(Object v, Buf o) {
        if (v == null) { o.u8(0); return; }
        if (v instanceof Boolean) { o.u8(1).u8(((Boolean) v) ? 1 : 0); return; }
        if (v instanceof Byte || v instanceof Short || v instanceof Integer || v instanceof Long) {
            o.u8(2).i64(((Number) v).longValue()); return;
        }
        if (v instanceof Float || v instanceof Double) {
            double d = ((Number) v).doubleValue();
            if (Double.isNaN(d) || Double.isInfinite(d))
                throw new SkaidbException("cannot bind NaN/Infinity");
            o.u8(3).i64(Double.doubleToLongBits(d)); return;
        }
        if (v instanceof java.math.BigDecimal) {
            java.math.BigDecimal bd = (java.math.BigDecimal) v;
            int scale = bd.scale();
            if (scale < 0) { bd = bd.setScale(0); scale = 0; }
            java.math.BigInteger mant = bd.unscaledValue();
            byte[] be = mant.toByteArray();               // big-endian, signed
            if (be.length > 16) throw new SkaidbException("decimal mantissa exceeds 128 bits");
            byte[] le = new byte[16];
            byte fill = (byte) (mant.signum() < 0 ? 0xff : 0x00);
            java.util.Arrays.fill(le, fill);
            for (int i = 0; i < be.length; i++) le[i] = be[be.length - 1 - i];
            o.u8(4).raw(le).u32(scale); return;
        }
        if (v instanceof CharSequence) {
            byte[] b = v.toString().getBytes(StandardCharsets.UTF_8);
            o.u8(5).u32(b.length).raw(b); return;
        }
        if (v instanceof byte[]) {
            byte[] b = (byte[]) v;
            o.u8(6).u32(b.length).raw(b); return;
        }
        if (v instanceof java.util.UUID) {
            java.util.UUID u = (java.util.UUID) v;
            Buf t = new Buf();
            long hi = u.getMostSignificantBits(), lo = u.getLeastSignificantBits();
            for (int i = 7; i >= 0; i--) t.u8((int) ((hi >>> (8 * i)) & 0xff));
            for (int i = 7; i >= 0; i--) t.u8((int) ((lo >>> (8 * i)) & 0xff));
            o.u8(7).raw(t.toBytes()); return;
        }
        if (v instanceof java.time.Instant) {
            o.u8(8).i64(((java.time.Instant) v).toEpochMilli()); return;
        }
        if (v instanceof java.util.Collection) {
            java.util.Collection<?> c = (java.util.Collection<?>) v;
            o.u8(9).u32(c.size());
            for (Object item : c) encodeInto(item, o);
            return;
        }
        if (v.getClass().isArray()) {
            int n = java.lang.reflect.Array.getLength(v);
            o.u8(9).u32(n);
            for (int i = 0; i < n; i++) encodeInto(java.lang.reflect.Array.get(v, i), o);
            return;
        }
        if (v instanceof java.util.Map) {
            java.util.Map<?, ?> m = (java.util.Map<?, ?>) v;
            o.u8(10).u32(m.size());
            for (java.util.Map.Entry<?, ?> e : m.entrySet()) {
                if (!(e.getKey() instanceof CharSequence))
                    throw new SkaidbException("document keys must be strings");
                byte[] k = e.getKey().toString().getBytes(StandardCharsets.UTF_8);
                o.u32(k.length).raw(k);
                encodeInto(e.getValue(), o);
            }
            return;
        }
        throw new SkaidbException("cannot bind value of type " + v.getClass().getName());
    }

    static final class Buf {
        private final java.io.ByteArrayOutputStream b = new java.io.ByteArrayOutputStream();
        Buf u8(int v) { b.write(v & 0xff); return this; }
        Buf u32(int v) { b.write(v & 0xff); b.write((v >>> 8) & 0xff); b.write((v >>> 16) & 0xff); b.write((v >>> 24) & 0xff); return this; }
        Buf u16(int v) { b.write(v & 0xff); b.write((v >>> 8) & 0xff); return this; }
        Buf i64(long v) { for (int i = 0; i < 8; i++) b.write((int) ((v >>> (8 * i)) & 0xff)); return this; }
        Buf raw(byte[] x) { b.write(x, 0, x.length); return this; }
        Buf str(String s) { byte[] x = s.getBytes(StandardCharsets.UTF_8); u32(x.length); return raw(x); }
        byte[] toBytes() { return b.toByteArray(); }
    }

    static final class Reader {
        private final byte[] buf;
        private int pos = 0;
        Reader(byte[] buf) { this.buf = buf; }
        byte[] take(int n) {
            if (pos + n > buf.length) throw new SkaidbException("truncated server message");
            byte[] s = new byte[n];
            System.arraycopy(buf, pos, s, 0, n);
            pos += n;
            return s;
        }
        int u8() { return take(1)[0] & 0xff; }
        int u16() { byte[] b = take(2); return (b[0] & 0xff) | ((b[1] & 0xff) << 8); }
        int u32() {
            byte[] b = take(4);
            return (b[0] & 0xff) | ((b[1] & 0xff) << 8) | ((b[2] & 0xff) << 16) | ((b[3] & 0xff) << 24);
        }
        long i64() {
            byte[] b = take(8);
            long v = 0;
            for (int i = 7; i >= 0; i--) v = (v << 8) | (b[i] & 0xffL);
            return v;
        }
        long u64() { return i64(); } // affected counts fit in a signed long
        byte[] blob() { return take(u32()); }
        String text() { return new String(blob(), StandardCharsets.UTF_8); }
    }
    // ---- Pool --------------------------------------------------------------

    // Leading keywords of statements that never write: everything else counts
    // as a write for read-your-writes affinity (a read taken for a write only
    // keeps the caller on its member a little longer).
    private static final java.util.Set<String> READ_KEYWORDS = new java.util.HashSet<>(java.util.Arrays.asList(
            "select", "show", "explain", "describe", "desc", "values", "with", "use"));

    /**
     * The database {@code sql} enters, when it is exactly one {@code USE}
     * statement the driver can read: {@code USE [DATABASE] name [;]}, the
     * keywords in any case, the name bare or in double quotes with a quote
     * inside doubled. {@code --} comments are not part of the statement, as
     * on the server. Null for everything else — a second statement, a block
     * comment, a name spelled another way — which the driver leaves alone.
     */
    static String usedDatabase(String sql) {
        if (sql.contains("--")) sql = withoutLineComments(sql);
        int n = sql.length();
        int i = skipSpace(sql, 0);
        if (!sql.regionMatches(true, i, "USE", 0, 3)) return null;
        int at = skipSpace(sql, i + 3);
        if (at == i + 3) return null;                      // USER, USEFUL, a bare USE
        StringBuilder name = new StringBuilder();
        int end = nameAt(sql, at, name);
        if (end < 0) return null;
        int next = skipSpace(sql, end);
        // DATABASE is the optional keyword only with a name after it;
        // alone it is the name, as the server reads it.
        if (sql.charAt(at) != '"' && name.toString().equalsIgnoreCase("DATABASE")
                && next > end && next < n && sql.charAt(next) != ';') {
            end = nameAt(sql, next, name);
            if (end < 0) return null;
            next = skipSpace(sql, end);
        }
        if (next < n && sql.charAt(next) == ';') next = skipSpace(sql, next + 1);
        return next == n && name.length() > 0 ? name.toString() : null;
    }

    /**
     * {@code sql} without its {@code --} comments, each of which runs to
     * the end of its line — except where the two dashes stand inside a
     * double-quoted name or a single-quoted string.
     */
    static String withoutLineComments(String sql) {
        StringBuilder out = new StringBuilder(sql.length());
        char quote = 0;
        for (int i = 0, n = sql.length(); i < n; i++) {
            char ch = sql.charAt(i);
            if (quote != 0) {
                out.append(ch);
                if (ch == quote) quote = 0;
            } else if (ch == '-' && i + 1 < n && sql.charAt(i + 1) == '-') {
                int eol = sql.indexOf('\n', i);
                if (eol < 0) break;
                out.append('\n');
                i = eol;
            } else {
                out.append(ch);
                if (ch == '"' || ch == '\'') quote = ch;
            }
        }
        return out.toString();
    }

    /**
     * {@code sql} as the one statement it is — its {@code --} comments
     * gone, trimmed, without the optional {@code ;} that ends it — or null
     * when it is none (empty) or more than one (a {@code ;} is left). What
     * the driver reads a session statement from; anything it cannot read
     * as exactly one statement it leaves alone.
     */
    static String oneStatement(String sql) {
        String s = (sql.contains("--") ? withoutLineComments(sql) : sql).trim();
        if (s.endsWith(";")) s = s.substring(0, s.length() - 1).trim();
        return s.isEmpty() || s.indexOf(';') >= 0 ? null : s;
    }

    /**
     * Whether the first word of {@code sql} is {@code BEGIN}: {@code
     * BEGIN}, {@code BEGIN TRANSACTION}, {@code BEGIN ATOMIC ...}. Answered
     * with success, such a statement has opened a transaction on the
     * connection (see {@link Connection#run(String, boolean, int)}).
     */
    static boolean beginsTransaction(String sql) {
        String s = sql.contains("--") ? withoutLineComments(sql) : sql;
        int i = skipSpace(s, 0), end = i + 5;
        if (!s.regionMatches(true, i, "BEGIN", 0, 5)) return false;
        return end == s.length() || !(Character.isLetterOrDigit(s.charAt(end)) || s.charAt(end) == '_');
    }

    /** {@link #endsTransaction}: the statement is {@code COMMIT [TRANSACTION]}. */
    static final int ENDS_COMMIT = 1;
    /** {@link #endsTransaction}: the statement is {@code ROLLBACK [TRANSACTION]}. */
    static final int ENDS_ROLLBACK = 2;

    /**
     * Whether {@code sql} is exactly the statement that ends a transaction:
     * {@link #ENDS_COMMIT} for {@code COMMIT [TRANSACTION]}, {@link
     * #ENDS_ROLLBACK} for {@code ROLLBACK [TRANSACTION]}, 0 for everything
     * else.
     */
    static int endsTransaction(String sql) {
        String s = oneStatement(sql);
        if (s == null) return 0;
        String[] words = s.split("\\s+");
        if (words.length > 2 || (words.length == 2 && !words[1].equalsIgnoreCase("TRANSACTION"))) return 0;
        if (words[0].equalsIgnoreCase("COMMIT")) return ENDS_COMMIT;
        if (words[0].equalsIgnoreCase("ROLLBACK")) return ENDS_ROLLBACK;
        return 0;
    }

    /**
     * The session setting {@code sql} makes, when it is exactly one {@code
     * SET CONSISTENCY ...}, {@code SET SCAN BUDGET ...} or {@code SET
     * SEARCH WAIT ...} statement: its kind ({@code consistency}, {@code
     * scan budget} or {@code search wait}), then the statement to send
     * again on a new connection — as written, less its comments and its
     * semicolon — or null when it puts the setting back ({@code ...
     * DEFAULT}, and {@code SET SEARCH WAIT OFF}, which is the same), so
     * that nothing is to be sent again. Null for
     * everything else. The driver reads no further than the kind: what
     * the setting is, is between the application and the server.
     */
    static String[] sessionSetting(String sql) {
        String s = oneStatement(sql);
        if (s == null) return null;
        String[] words = s.split("\\s+");
        if (words.length < 2 || !words[0].equalsIgnoreCase("SET")) return null;
        String kind;
        int value;
        if (words[1].equalsIgnoreCase("CONSISTENCY")) {
            kind = "consistency";
            value = 2;
        } else if (words.length > 2 && words[1].equalsIgnoreCase("SCAN") && words[2].equalsIgnoreCase("BUDGET")) {
            kind = "scan budget";
            value = 3;
        } else if (words.length > 2 && words[1].equalsIgnoreCase("SEARCH") && words[2].equalsIgnoreCase("WAIT")) {
            kind = "search wait";
            value = 3;
        } else {
            return null;
        }
        boolean back = words.length > value && (words[value].equalsIgnoreCase("DEFAULT")
                || (kind.equals("search wait") && words[value].equalsIgnoreCase("OFF")));
        return new String[] { kind, back ? null : s };
    }

    private static int skipSpace(String sql, int i) {
        while (i < sql.length() && Character.isWhitespace(sql.charAt(i))) i++;
        return i;
    }

    /**
     * Read the database name that starts at {@code i} into {@code name}:
     * double-quoted, a quote inside doubled, or bare (letters, digits and
     * underscores, not starting with a digit). The index just past it; -1
     * when no name starts there.
     */
    private static int nameAt(String sql, int i, StringBuilder name) {
        int n = sql.length();
        name.setLength(0);
        if (i < n && sql.charAt(i) == '"') {
            for (i++; i < n; i++) {
                char ch = sql.charAt(i);
                if (ch != '"') {
                    name.append(ch);
                } else if (i + 1 < n && sql.charAt(i + 1) == '"') {
                    name.append('"');
                    i++;
                } else {
                    return i + 1;
                }
            }
            return -1;                                     // no closing quote
        }
        int start = i;
        while (i < n && (Character.isLetterOrDigit(sql.charAt(i)) || sql.charAt(i) == '_')) i++;
        if (i == start || Character.isDigit(sql.charAt(start))) return -1;
        name.append(sql, start, i);
        return i;
    }

    /**
     * Whether {@code sql} counts as a write: its first keyword, after
     * whitespace, comments and opening parentheses, is not a read keyword.
     */
    static boolean isWrite(String sql) {
        int i = 0, n = sql.length();
        while (i < n) {
            char ch = sql.charAt(i);
            if (Character.isWhitespace(ch) || ch == '(') {
                i++;
            } else if (sql.startsWith("--", i)) {
                int j = sql.indexOf('\n', i);
                i = j < 0 ? n : j + 1;
            } else if (sql.startsWith("/*", i)) {
                int j = sql.indexOf("*/", i + 2);
                i = j < 0 ? n : j + 2;
            } else {
                break;
            }
        }
        int j = i;
        while (j < n && (Character.isLetter(sql.charAt(j)) || sql.charAt(j) == '_')) j++;
        return !READ_KEYWORDS.contains(sql.substring(i, j).toLowerCase(java.util.Locale.ROOT));
    }

    /**
     * Whether a failed dial says something about the member's health. A
     * refused login is the caller's problem, not the member's — except a
     * capacity refusal, which is the member being full.
     */
    static boolean memberFault(Throwable e) {
        if (e instanceof IOException) return true;
        String msg = e.getMessage() == null ? "" : e.getMessage();
        if (msg.startsWith("authentication denied")) return msg.contains("too many connections:");
        return !msg.startsWith("server signature mismatch");
    }

    /**
     * How a {@link Pool} picks the member for a checkout (PROTOCOL.md §6.1).
     */
    public enum LoadBalancing {
        /**
         * Any idle connection; a new connection dials the usable members in
         * random order and sticks to the member it reached. The default.
         */
        RANDOM,
        /** The next usable member in endpoint order. */
        ROUND_ROBIN,
        /**
         * Of two usable members picked at random, the one with the lower
         * round-trip average × (checked-out connections + 1). A member not
         * measured yet, or not in the last 2 s, scores 0, so it is tried.
         */
        LEAST_LATENCY;

        /** {@code random}, {@code round_robin} or {@code least_latency}. */
        public static LoadBalancing parse(String name) {
            switch (name == null ? "" : name.toLowerCase(java.util.Locale.ROOT)) {
                case "random": return RANDOM;
                case "round_robin": return ROUND_ROBIN;
                case "least_latency": return LEAST_LATENCY;
                default: throw new SkaidbException("unknown load_balancing " + name
                        + " (use random, round_robin or least_latency)");
            }
        }
    }

    /** Which idle connection a {@link Pool} hands out first. */
    public enum IdleOrder {
        /**
         * The most recently returned, so a quiet pool keeps few sockets warm.
         * The default.
         */
        LIFO,
        /**
         * The longest idle, so every idle connection keeps being used and a
         * server-side idle timeout never finds one.
         */
        FIFO;

        /** {@code lifo} or {@code fifo}. */
        public static IdleOrder parse(String name) {
            switch (name == null ? "" : name.toLowerCase(java.util.Locale.ROOT)) {
                case "lifo": return LIFO;
                case "fifo": return FIFO;
                default: throw new SkaidbException("unknown idle_order " + name + " (use lifo or fifo)");
            }
        }
    }

    /**
     * How a {@link Pool} sizes itself and balances across the cluster's
     * members, as a mutable builder. Every setting starts at the default of
     * PROTOCOL.md §6.1, the rules every skaidb driver shares, so {@code new
     * PoolOptions()} gives the pool {@code new Pool(dsn)} gives.
     *
     * <pre>{@code
     * new Skaidb.Pool("skaidb://app:pw@db1,db2,db3/app", new Skaidb.PoolOptions()
     *         .maxSize(16)
     *         .loadBalancing(Skaidb.LoadBalancing.LEAST_LATENCY)
     *         .discover(true)
     *         .readYourWrites(Duration.ofSeconds(2)));
     * }</pre>
     */
    public static final class PoolOptions {
        int maxSize = 10;
        LoadBalancing loadBalancing = LoadBalancing.RANDOM;
        IdleOrder idleOrder = IdleOrder.LIFO;
        boolean discover = false;
        java.time.Duration refreshInterval = java.time.Duration.ofSeconds(60);
        java.time.Duration readYourWrites = java.time.Duration.ZERO;
        int ejectErrors = 3;
        double ejectLatencyFactor = 3.0;
        java.time.Duration ejectLatencyFloor = java.time.Duration.ofMillis(50);
        java.time.Duration ejectBackoff = java.time.Duration.ofSeconds(5);
        java.time.Duration ejectBackoffMax = java.time.Duration.ofSeconds(60);

        public PoolOptions() {}

        /** Idle connections kept (default 10, at least 1); checkouts are not bounded. */
        public PoolOptions maxSize(int maxSize) {
            if (maxSize < 1) throw new SkaidbException("maxsize must be >= 1");
            this.maxSize = maxSize;
            return this;
        }
        /** The checkout policy (default {@link LoadBalancing#RANDOM}). */
        public PoolOptions loadBalancing(LoadBalancing policy) {
            if (policy == null) throw new SkaidbException("load_balancing must not be null");
            this.loadBalancing = policy;
            return this;
        }
        /** {@code random} (default), {@code round_robin} or {@code least_latency}. */
        public PoolOptions loadBalancing(String policy) { this.loadBalancing = LoadBalancing.parse(policy); return this; }
        /** Which idle connection goes out first (default {@link IdleOrder#LIFO}). */
        public PoolOptions idleOrder(IdleOrder order) {
            if (order == null) throw new SkaidbException("idle_order must not be null");
            this.idleOrder = order;
            return this;
        }
        /** {@code lifo} (default) or {@code fifo}. */
        public PoolOptions idleOrder(String order) { this.idleOrder = IdleOrder.parse(order); return this; }
        /**
         * Learn the members with {@code SHOW ENDPOINTS} (server 0.327 or
         * newer) on the first connection to each member and every
         * {@link #refreshInterval} after (default off): members that join are
         * added, members that leave are dropped (a seed is kept, marked
         * {@code unlisted}), and members reported {@code resyncing} or
         * {@code unreachable} get no new connections until they are
         * {@code ready}.
         */
        public PoolOptions discover(boolean discover) { this.discover = discover; return this; }
        /**
         * How often discovery re-reads the members (default 60 s); every 5 s
         * instead while a listed member is not ready.
         */
        public PoolOptions refreshInterval(java.time.Duration interval) {
            this.refreshInterval = nonNegative(interval, "refresh_interval");
            return this;
        }
        /**
         * How long after a write checkouts under the same affinity key go to
         * the member that took it (default zero = off). See
         * {@link Pool#acquire(Object)}.
         */
        public PoolOptions readYourWrites(java.time.Duration window) {
            this.readYourWrites = nonNegative(window, "read_your_writes");
            return this;
        }
        /**
         * Consecutive transport failures (failed dial, I/O error or timeout
         * mid-request, capacity refusal) that eject a member (default 3).
         * Statement errors and refused logins do not count.
         */
        public PoolOptions ejectErrors(int n) {
            if (n < 1) throw new SkaidbException("eject_errors must be >= 1");
            this.ejectErrors = n;
            return this;
        }
        /**
         * Eject a member whose round-trip average is above this many times
         * the other usable members' median and more than
         * {@link #ejectLatencyFloor} above it (default 3; 0 disables). The
         * fastest of a member's first three round trips seeds its average, so
         * a statement that stalls in the application (a CPU-bound start-up)
         * cannot get a healthy member ejected; the warning names the average,
         * the median and the slowest of the member's last 10 round trips.
         */
        public PoolOptions ejectLatencyFactor(double factor) {
            if (!(factor >= 0)) throw new SkaidbException("eject_latency_factor must be >= 0");
            this.ejectLatencyFactor = factor;
            return this;
        }
        /** See {@link #ejectLatencyFactor} (default 50 ms). */
        public PoolOptions ejectLatencyFloor(java.time.Duration floor) {
            this.ejectLatencyFloor = nonNegative(floor, "eject_latency_floor");
            return this;
        }
        /**
         * How long an ejection lasts (default 5 s), doubled for each repeat up
         * to {@link #ejectBackoffMax}; then a background probe re-admits the
         * member.
         */
        public PoolOptions ejectBackoff(java.time.Duration backoff) {
            this.ejectBackoff = nonNegative(backoff, "eject_backoff");
            return this;
        }
        /**
         * The longest ejection (default 60 s); a member healthy this long
         * after a re-admission starts over at {@link #ejectBackoff}.
         */
        public PoolOptions ejectBackoffMax(java.time.Duration max) {
            this.ejectBackoffMax = nonNegative(max, "eject_backoff_max");
            return this;
        }

        PoolOptions copy() {
            PoolOptions c = new PoolOptions();
            c.maxSize = maxSize; c.loadBalancing = loadBalancing; c.idleOrder = idleOrder;
            c.discover = discover; c.refreshInterval = refreshInterval;
            c.readYourWrites = readYourWrites; c.ejectErrors = ejectErrors;
            c.ejectLatencyFactor = ejectLatencyFactor; c.ejectLatencyFloor = ejectLatencyFloor;
            c.ejectBackoff = ejectBackoff; c.ejectBackoffMax = ejectBackoffMax;
            return c;
        }

        private static java.time.Duration nonNegative(java.time.Duration d, String what) {
            if (d == null || d.isNegative()) throw new SkaidbException(what + " must be >= 0");
            return d;
        }
    }

    /**
     * A thread-safe pool of connections, balanced across the cluster's
     * members.
     *
     * <p>{@code maxsize} bounds the connections kept IDLE, not the number
     * checked out: a burst creates extras and the surplus is closed on return.
     * Pooled connections are dialed with the pool's connect options, so they
     * inherit TLS, credentials, consistency and the session database, and
     * every borrower gets one in that session: what a borrower changed
     * with {@code USE}, {@code SET CONSISTENCY}, {@code SET SCAN BUDGET} or
     * {@code SET SEARCH WAIT}, or left open with {@code BEGIN}, is put back when the connection is
     * returned (see {@link #release}). One
     * that loses its socket re-dials in the pool's order (usable members
     * first, the one it lost last). An idle connection the server has
     * closed meanwhile is not handed out: a checkout looks at the socket
     * first, as a statement does.
     *
     * <p>This matters more in Java than elsewhere: a {@code Connection}
     * serializes every statement through one socket, so threads sharing one
     * connection queue behind each other. A pool gives each worker its own.
     *
     * <pre>{@code
     * try (Skaidb.Pool pool = new Skaidb.Pool("skaidb://u:p@h1:7000,h2:7000/app", 8)) {
     *     long n = pool.withConnection(c -> {
     *         Skaidb.ResultSet rs = c.query("SELECT count(*) AS n FROM t");
     *         rs.next();
     *         return rs.getLong("n");
     *     });
     * }
     * }</pre>
     *
     * <p>Balancing follows PROTOCOL.md §6.1, the rules every skaidb driver
     * shares, set through {@link PoolOptions}:
     * <ul>
     * <li>{@link LoadBalancing}: {@code RANDOM} (default: each new connection
     *     dials the members in random order), {@code ROUND_ROBIN} (checkouts
     *     rotate over the members) or {@code LEAST_LATENCY} (of two members
     *     picked at random, the one with the lower latency average ×
     *     checked-out connections).</li>
     * <li>{@link IdleOrder}: {@code LIFO} (default) or {@code FIFO}.</li>
     * <li>Discovery ({@link PoolOptions#discover}): the members come from
     *     {@code SHOW ENDPOINTS}; resyncing and unreachable ones get no new
     *     connections.</li>
     * <li>Health ejection: a member with {@link PoolOptions#ejectErrors}
     *     consecutive transport failures, or whose latency average is far
     *     above the other members', gets no connections for
     *     {@link PoolOptions#ejectBackoff} (doubling per repeat), then a
     *     background probe re-admits it. The last usable member is never
     *     ejected. Ejections and re-admissions are logged at WARNING on the
     *     {@code com.skaidb.pool} {@link System.Logger}.</li>
     * <li>Read-your-writes ({@link PoolOptions#readYourWrites}): checkouts
     *     under an affinity key follow the member that took the key's last
     *     write.</li>
     * </ul>
     * The probe and discovery refresh run on one daemon thread per pool,
     * started on first need and stopped by {@link #close}.
     */
    public static final class Pool implements AutoCloseable {
        /** Work handed a pooled connection. */
        public interface Work<T> { T run(Connection conn); }

        /** One member as {@link #members()} saw it: a snapshot. */
        public static final class Member {
            /** The endpoint the pool dials, {@code host:port}. */
            public final String endpoint;
            /** The member's own name from {@code SHOW ENDPOINTS}; null until discovered. */
            public final String canonical;
            /** {@code ready}, {@code ejected}, {@code resyncing}, {@code unreachable} or {@code unlisted}. */
            public final String state;
            /** The round-trip average in milliseconds; null until measured. */
            public final Double latencyMs;
            /** Connections to it checked out now. */
            public final int inUse;
            /** Idle connections to it in the pool. */
            public final int idle;
            /** Whether it is a configured endpoint (discovery never drops a seed). */
            public final boolean seed;

            Member(String endpoint, String canonical, String state, Double latencyMs,
                   int inUse, int idle, boolean seed) {
                this.endpoint = endpoint; this.canonical = canonical; this.state = state;
                this.latencyMs = latencyMs; this.inUse = inUse; this.idle = idle; this.seed = seed;
            }

            @Override public String toString() {
                return endpoint + (canonical == null || canonical.equals(endpoint) ? "" : " (" + canonical + ")")
                    + " " + state + (latencyMs == null ? "" : String.format(java.util.Locale.ROOT, " %.2f ms", latencyMs))
                    + " in_use=" + inUse + " idle=" + idle + (seed ? " seed" : "");
            }
        }

        /** One member as the pool sees it; guarded by the pool's monitor. */
        static final class MemberState {
            final String endpoint;      // what the pool dials
            final boolean seed;         // configured: discovery never drops it
            String canonical;           // its own SHOW ENDPOINTS name
            String listed = "ready";    // ready | resyncing | unreachable | unlisted
            double ewma;                // round-trip average, ns; meaningful once seeded
            boolean seeded;             // until then the member counts as not measured
            final java.util.List<Long> firsts = new ArrayList<>();   // round trips before it is seeded, ns
            final java.util.ArrayDeque<Long> recent = new java.util.ArrayDeque<>();   // the last RECENT_SAMPLES, ns
            int samples;
            long lastSample;            // System.nanoTime() of the latest sample
            int errors;                 // consecutive transport failures
            boolean ejected;
            long ejectedUntil;
            int ejections;
            boolean readmitted;         // a probe re-admitted it at least once
            long readmittedAt;
            int inUse;
            boolean probing;

            MemberState(String endpoint, boolean seed) {
                this.endpoint = endpoint;
                this.seed = seed;
            }

            /** Measure the member afresh (a re-admission, back to ready). */
            void resetLatency() {
                ewma = 0;
                seeded = false;
                firsts.clear();
                recent.clear();
                samples = 0;
            }
        }

        /** Where read-your-writes sends an affinity key's checkouts, and until when. */
        private static final class Affinity {
            final String endpoint;
            final long until;
            Affinity(String endpoint, long until) { this.endpoint = endpoint; this.until = until; }
        }

        // Latency EWMA: the fastest of a member's first round trips seeds it
        // (a round trip is only ever lengthened — by the member, the network
        // or this process stalling — so a slow first statement cannot set
        // it); then each round trip moves it 5% toward it, and no sample
        // counts for more than 10x the larger of the current average and the
        // ejection floor — one slow query does not eject a healthy member, a
        // member that stays slow is ejected within a few dozen statements.
        private static final int EWMA_SEED_SAMPLES = 3;
        private static final double EWMA_WEIGHT = 0.05;
        private static final double EWMA_CLAMP = 10.0;
        /** Round trips a latency ejection's warning reports the slowest of. */
        private static final int RECENT_SAMPLES = 10;
        /** Round trips a member (and at least one other) needs before its average can eject it. */
        private static final int EWMA_MIN_SAMPLES = 10;
        /**
         * A least-latency average older than this scores like an unmeasured
         * one, so a lightly loaded pool keeps re-measuring every member
         * instead of settling forever on whichever answered fastest once.
         */
        private static final long STALE_SAMPLE_NANOS = 2_000_000_000L;
        /**
         * Discovery refresh while a listed member is not ready: a member is
         * often unreachable or resyncing only for seconds (a peer's circuit
         * breaker right after it restarts), and waiting a whole refresh
         * interval to let it back in leaves the load on the others.
         */
        private static final long REFRESH_NOT_READY_NANOS = 5_000_000_000L;
        /** How often the background thread checks for members due a re-probe. */
        private static final long MAINTAIN_TICK_MS = 250;
        /**
         * The read bound for probes and member listings: the background
         * thread serves every member, so one that hangs must not stall it.
         */
        private static final int BACKGROUND_TIMEOUT_MS = 10_000;
        /** Affinity keys kept before the expired ones are swept. */
        private static final int AFFINITY_SWEEP = 4096;
        private static final System.Logger LOG = System.getLogger("com.skaidb.pool");

        private final ConnectOptions opts;
        /** The session every borrower gets a connection in: the pool's database, nothing else set. */
        private final Session home;
        private final int maxsize;
        private final LoadBalancing policy;
        private final boolean fifo;
        private final boolean discover;
        // Durations in nanoseconds.
        private final long refreshInterval;
        private final long readYourWrites;
        private final long ejectFloor;
        private final long backoff;
        private final long backoffMax;
        private final int ejectErrors;
        private final double ejectFactor;

        // Everything below is guarded by this pool's monitor.
        private final java.util.ArrayDeque<Connection> idle = new java.util.ArrayDeque<>();
        /** By the endpoint the pool dials, seeds first. */
        final Map<String, MemberState> members = new LinkedHashMap<>();
        private final Map<Object, Affinity> affinity = new java.util.HashMap<>();
        private int rr = -1;
        boolean discoveryOff = false;
        long nextRefresh;
        private Thread maintainer;
        private boolean closed = false;

        /** A pool over {@code dsn} (see {@link Skaidb#connect(String)}) keeping up to 10 idle connections. */
        public Pool(String dsn) { this(dsn, 10); }

        /** A pool over {@code dsn} keeping up to {@code maxsize} idle connections. */
        public Pool(String dsn, int maxsize) { this(parseDsn(dsn), new PoolOptions().maxSize(maxsize)); }

        /** A pool over {@code dsn}, sized and balanced by {@code options}. */
        public Pool(String dsn, PoolOptions options) { this(parseDsn(dsn), options); }

        /** A pool dialing with {@code connect}, with the default pool options. */
        public Pool(ConnectOptions connect) { this(connect, new PoolOptions()); }

        /** A pool dialing with {@code connect}, sized and balanced by {@code options}. */
        public Pool(ConnectOptions connect, PoolOptions options) {
            this.opts = connect.copy().validate();
            this.home = new Session(opts.database, null, null, null);
            PoolOptions o = options.copy();
            this.maxsize = o.maxSize;
            this.policy = o.loadBalancing;
            this.fifo = o.idleOrder == IdleOrder.FIFO;
            this.discover = o.discover;
            this.refreshInterval = nanos(o.refreshInterval);
            this.readYourWrites = nanos(o.readYourWrites);
            this.ejectErrors = o.ejectErrors;
            this.ejectFactor = o.ejectLatencyFactor;
            this.ejectFloor = nanos(o.ejectLatencyFloor);
            this.backoff = nanos(o.ejectBackoff);
            this.backoffMax = nanos(o.ejectBackoffMax);
            for (String ep : opts.seeds) members.putIfAbsent(ep, new MemberState(ep, true));
            this.nextRefresh = System.nanoTime();
        }

        /** A duration in nanoseconds, saturated well clear of overflow when added to a clock reading. */
        private static long nanos(java.time.Duration d) {
            try {
                return Math.min(d.toNanos(), Long.MAX_VALUE / 4);
            } catch (ArithmeticException e) {
                return Long.MAX_VALUE / 4;
            }
        }

        // -- checkout / checkin --

        /** Check out a usable connection under the pool-wide affinity key. */
        public Connection acquire() { return acquire(null); }

        /**
         * Check out a usable connection: an idle one to the member the policy
         * picks, or a new one dialed to it (falling back to the other members).
         * {@code affinity} scopes read-your-writes: within
         * {@link PoolOptions#readYourWrites} of a write made on a connection
         * checked out under the same key (a user id, a session id), the
         * checkout goes to the member that took the write, which reads it back
         * at any consistency. Null is the pool-wide key.
         */
        public Connection acquire(Object affinity) {
            for (;;) {
                Connection c;
                java.util.List<Connection> stale = new java.util.ArrayList<>();
                java.util.List<String> order = null;
                synchronized (this) {
                    if (closed) throw new SkaidbException("pool is closed");
                    MemberState target = pick(affinity);
                    c = takeIdle(target, stale);
                    if (c == null) order = order(target, null);
                }
                for (Connection s : stale) s.close();
                if (c == null) {
                    c = new Connection(opts, this, order, 0);
                    synchronized (this) { c.poolEp = c.connectedEp; }
                    discoverThrough(c);
                    if (!c.isUsable()) {
                        c.close();
                        continue;
                    }
                } else if (!c.stillUsable()) {
                    // A connection that broke, or that the server closed,
                    // while it sat idle: drop it, try again.
                    c.close();
                    continue;
                }
                synchronized (this) {
                    MemberState m = members.get(c.poolEp);
                    if (m != null) m.inUse++;
                    c.poolAffinity = affinity;
                    c.poolOut = true;
                }
                return c;
            }
        }

        /**
         * Return a connection. The next borrower gets it in the pool's own
         * session, so first it is put back there ({@link
         * Connection#restore}) if its borrower moved it: a transaction
         * left open is rolled back, the pool's database entered again
         * ({@code default} for a pool without one), a scan budget, a search
         * wait and a consistency override put back to their defaults. A borrower
         * that changed nothing costs no round trip. The connection is
         * closed instead of kept if it cannot be put back, if it is broken
         * or still streaming, if its member is ejected, not ready or
         * gone, or if the idle set is full.
         */
        public void release(Connection c) {
            // Whether it would be kept at all: nothing is sent to put a
            // connection back that is closed anyway.
            boolean wanted;
            synchronized (this) {
                MemberState m = members.get(c.poolEp);
                wanted = !closed && m != null && usable(m) && idle.size() < maxsize;
            }
            // Outside the pool's monitor: it may take round trips.
            boolean own = wanted && c.restore(home);
            synchronized (this) {
                MemberState m = members.get(c.poolEp);
                if (c.poolOut) {
                    c.poolOut = false;
                    if (m != null && m.inUse > 0) m.inUse--;
                }
                if (own && !closed && m != null && usable(m) && idle.size() < maxsize) {
                    idle.addLast(c);
                    return;
                }
            }
            c.close();
        }

        /** Run {@code work} with a checked-out connection, returning it after. */
        public <T> T withConnection(Work<T> work) { return withConnection(null, work); }

        /** {@link #withConnection(Work)} under an affinity key; see {@link #acquire(Object)}. */
        public <T> T withConnection(Object affinity, Work<T> work) {
            Connection c = acquire(affinity);
            try {
                return work.run(c);
            } finally {
                release(c);
            }
        }

        /**
         * Run {@code body} in a transaction opened with {@code BEGIN}, at
         * most three times, on one checked-out connection: {@link
         * #transaction(TransactionBody, int, String) transaction(body, 3,
         * "BEGIN")}.
         */
        public <T> T transaction(TransactionBody<T> body) {
            return transaction(body, TRANSACTION_ATTEMPTS, TRANSACTION_BEGIN);
        }

        /**
         * Run {@code body} in a transaction opened with {@code BEGIN}, at
         * most {@code attempts} times, on one checked-out connection: {@link
         * #transaction(TransactionBody, int, String) transaction(body,
         * attempts, "BEGIN")}.
         */
        public <T> T transaction(TransactionBody<T> body, int attempts) {
            return transaction(body, attempts, TRANSACTION_BEGIN);
        }

        /**
         * {@link Connection#transaction(TransactionBody, int, String)} on
         * one connection checked out for the whole transaction — {@code
         * begin}, every run of the body and {@code COMMIT} or {@code
         * ROLLBACK} travel on that one socket — and returned to the pool
         * after. The checkout is under the pool-wide affinity key; for a key
         * of your own, {@code withConnection(key, c -> c.transaction(body))}.
         *
         * @throws SkaidbException {@code attempts} below 1, or a null {@code
         *     body} or {@code begin}, before a connection is checked out
         */
        public <T> T transaction(TransactionBody<T> body, int attempts, String begin) {
            checkTransaction(body, attempts, begin);
            return withConnection(c -> c.transaction(body, attempts, begin));
        }

        /**
         * The members as the pool sees them, for monitoring: endpoint,
         * discovered name, state, latency average, connections checked out and
         * idle, and whether each is a seed. Ordered by endpoint.
         */
        public synchronized java.util.List<Member> members() {
            Map<String, Integer> idleBy = new java.util.HashMap<>();
            for (Connection c : idle) idleBy.merge(c.poolEp, 1, Integer::sum);
            java.util.List<MemberState> sorted = new ArrayList<>(members.values());
            sorted.sort(java.util.Comparator.comparing((MemberState m) -> m.endpoint));
            java.util.List<Member> out = new ArrayList<>(sorted.size());
            for (MemberState m : sorted) {
                out.add(new Member(m.endpoint, m.canonical, m.ejected ? "ejected" : m.listed,
                    m.seeded ? m.ewma / 1e6 : null, m.inUse, idleBy.getOrDefault(m.endpoint, 0), m.seed));
            }
            return java.util.Collections.unmodifiableList(out);
        }

        /**
         * Close the pool and every idle connection, and stop its background
         * thread. Checked-out connections are closed when they are returned.
         */
        @Override public void close() {
            java.util.List<Connection> drained;
            synchronized (this) {
                closed = true;
                drained = new java.util.ArrayList<>(idle);
                idle.clear();
                notifyAll();   // wakes the background thread, which then exits
            }
            for (Connection c : drained) c.close();
        }

        // -- choosing a member (callers hold the monitor) --

        private static boolean usable(MemberState m) {
            return !m.ejected && m.listed.equals("ready");
        }

        /**
         * The member this checkout should go to, or null for "any" (the
         * random policy, or no usable member at all).
         */
        private MemberState pick(Object key) {
            if (readYourWrites > 0) {
                Affinity hit = affinity.get(key);
                if (hit != null) {
                    MemberState m = members.get(hit.endpoint);
                    if (System.nanoTime() - hit.until >= 0 || m == null) affinity.remove(key);
                    else if (usable(m)) return m;
                }
            }
            java.util.List<MemberState> live = new ArrayList<>();
            for (MemberState m : members.values()) if (usable(m)) live.add(m);
            if (live.isEmpty() || policy == LoadBalancing.RANDOM) return null;
            if (policy == LoadBalancing.ROUND_ROBIN) {
                live.sort(java.util.Comparator.comparing((MemberState m) -> m.endpoint));
                rr = (rr + 1) % live.size();
                return live.get(rr);
            }
            if (live.size() == 1) return live.get(0);
            java.util.concurrent.ThreadLocalRandom rnd = java.util.concurrent.ThreadLocalRandom.current();
            int i = rnd.nextInt(live.size());
            int j = rnd.nextInt(live.size() - 1);
            if (j >= i) j++;
            MemberState a = live.get(i), b = live.get(j);
            long now = System.nanoTime();
            return score(a, now) <= score(b, now) ? a : b;
        }

        private static double score(MemberState m, long now) {
            // A member never measured, or not lately, scores 0: it is tried
            // and measured.
            if (!m.seeded || now - m.lastSample > STALE_SAMPLE_NANOS) return 0.0;
            return m.ewma * (m.inUse + 1);
        }

        /**
         * Remove and return an idle connection (to {@code target}, or to any
         * usable member), moving the idle connections found to belong to
         * members no longer usable into {@code stale} (to close outside the
         * monitor).
         */
        private Connection takeIdle(MemberState target, java.util.List<Connection> stale) {
            java.util.Iterator<Connection> it = fifo ? idle.iterator() : idle.descendingIterator();
            while (it.hasNext()) {
                Connection c = it.next();
                MemberState m = members.get(c.poolEp);
                if (m == null || !usable(m)) {
                    it.remove();
                    stale.add(c);
                    continue;
                }
                if (target == null || m == target) {
                    it.remove();
                    return c;
                }
            }
            return null;
        }

        /**
         * Endpoints to dial, best first: {@code first}, the other usable
         * members in random order, then the rest (resyncing/unreachable before
         * ejected, the soonest re-admission first) — a dial never has nowhere
         * to go while any member is configured. {@code exclude} goes last.
         */
        private java.util.List<String> order(MemberState first, String exclude) {
            java.util.List<MemberState> live = new ArrayList<>(), rest = new ArrayList<>();
            for (MemberState m : members.values()) {
                if (m == first) continue;
                (usable(m) ? live : rest).add(m);
            }
            java.util.Collections.shuffle(live);
            rest.sort((a, b) -> a.ejected != b.ejected ? (a.ejected ? 1 : -1)
                    : a.ejected ? Long.signum(a.ejectedUntil - b.ejectedUntil) : 0);
            java.util.List<String> eps = new ArrayList<>();
            if (first != null) eps.add(first.endpoint);
            for (MemberState m : live) eps.add(m.endpoint);
            for (MemberState m : rest) eps.add(m.endpoint);
            if (exclude != null && eps.size() > 1 && eps.remove(exclude)) eps.add(exclude);
            return eps;
        }

        // -- what connections report (any thread) --

        /** A pooled connection re-dialing: the pool's order, the member it lost last. */
        synchronized java.util.List<String> dialOrder(String exclude) {
            return order(null, exclude);
        }

        synchronized void roundTrip(Connection conn, long elapsed) {
            String ep = conn.connectedEp;
            if (ep == null) return;
            if (!ep.equals(conn.poolEp)) {
                // The connection re-dialed to another member mid-checkout.
                if (conn.poolOut) {
                    MemberState old = conn.poolEp == null ? null : members.get(conn.poolEp);
                    if (old != null && old.inUse > 0) old.inUse--;
                    MemberState now = members.get(ep);
                    if (now != null) now.inUse++;
                }
                conn.poolEp = ep;
            }
            MemberState m = members.get(ep);
            if (m == null) return;
            m.errors = 0;
            if (m.recent.size() == RECENT_SAMPLES) m.recent.removeFirst();
            m.recent.addLast(elapsed);
            if (!m.seeded) {
                m.firsts.add(elapsed);
                if (m.firsts.size() >= EWMA_SEED_SAMPLES) {
                    m.ewma = java.util.Collections.min(m.firsts);
                    m.seeded = true;
                    m.firsts.clear();
                }
            } else {
                double cap = EWMA_CLAMP * Math.max(m.ewma, ejectFloor);
                m.ewma += EWMA_WEIGHT * (Math.min(elapsed, cap) - m.ewma);
            }
            m.samples++;
            m.lastSample = System.nanoTime();
            // Only a member still in rotation: round trips finishing on
            // connections checked out before an ejection must not eject it
            // again (and stretch its backoff).
            if (usable(m) && m.seeded && m.samples >= EWMA_MIN_SAMPLES && ejectFactor > 0) {
                java.util.List<Double> others = new ArrayList<>();
                for (MemberState o : members.values()) {
                    if (o != m && usable(o) && o.seeded && o.samples >= EWMA_MIN_SAMPLES) others.add(o.ewma);
                }
                if (!others.isEmpty()) {
                    java.util.Collections.sort(others);
                    double median = others.get((others.size() - 1) / 2);   // the lower middle when even
                    if (m.ewma > ejectFactor * median && m.ewma - median > ejectFloor) {
                        eject(m, String.format(java.util.Locale.ROOT,
                            "latency %.1f ms vs median %.1f ms; slowest of the last %d round trips %.1f ms",
                            m.ewma / 1e6, median / 1e6, m.recent.size(), java.util.Collections.max(m.recent) / 1e6));
                    }
                }
            }
        }

        synchronized void failed(String ep) {
            MemberState m = members.get(ep);
            if (m == null) return;
            m.errors++;
            if (m.errors >= ejectErrors && !m.ejected) eject(m, m.errors + " consecutive connection failures");
        }

        synchronized void closedOut(Connection conn) {
            if (!conn.poolOut) return;
            conn.poolOut = false;
            MemberState m = members.get(conn.poolEp);
            if (m != null && m.inUse > 0) m.inUse--;
        }

        void wrote(Connection conn) {
            if (readYourWrites <= 0) return;
            long now = System.nanoTime();
            synchronized (this) {
                if (!conn.poolOut || conn.connectedEp == null) return;
                if (affinity.size() >= AFFINITY_SWEEP) affinity.values().removeIf(a -> a.until - now <= 0);
                affinity.put(conn.poolAffinity, new Affinity(conn.connectedEp, now + readYourWrites));
            }
        }

        // -- ejection and re-admission --

        /**
         * Take {@code m} out of rotation and close its idle connections
         * (caller holds the monitor) — unless it is the last usable member: a
         * slow or flaky member beats none.
         */
        private void eject(MemberState m, String why) {
            boolean another = false;
            for (MemberState o : members.values()) if (o != m && usable(o)) another = true;
            if (!another) return;
            long now = System.nanoTime();
            if (!m.readmitted || now - m.readmittedAt > backoffMax) m.ejections = 0;   // healthy for a while: start over
            m.ejections++;
            m.ejected = true;
            m.ejectedUntil = now + backoffFor(m);
            for (java.util.Iterator<Connection> it = idle.iterator(); it.hasNext();) {
                Connection c = it.next();
                if (m.endpoint.equals(c.poolEp)) {
                    it.remove();
                    c.close();
                }
            }
            LOG.log(System.Logger.Level.WARNING, "skaidb pool: ejecting {0} ({1})", m.endpoint, why);
            ensureMaintainer();
        }

        /** The ejection length for {@code m}'s current repeat count, in nanoseconds. */
        long backoffFor(MemberState m) {
            long b = backoff;
            for (int i = 1; i < m.ejections && b < backoffMax; i++) b *= 2;
            return Math.min(b, backoffMax);
        }

        /**
         * Start the background thread (caller holds the monitor): it
         * re-probes ejected members and refreshes discovery. A daemon, so it
         * never keeps the JVM alive.
         */
        private void ensureMaintainer() {
            if (maintainer != null || closed) return;
            Thread t = new Thread(this::maintain, "skaidb-pool");
            t.setDaemon(true);
            maintainer = t;
            t.start();
        }

        private void maintain() {
            for (;;) {
                java.util.List<MemberState> due = new ArrayList<>();
                boolean refresh;
                synchronized (this) {
                    try {
                        if (!closed) wait(MAINTAIN_TICK_MS);
                    } catch (InterruptedException e) {
                        return;
                    }
                    if (closed) return;
                    long now = System.nanoTime();
                    for (MemberState m : members.values()) {
                        if (m.ejected && now - m.ejectedUntil >= 0 && !m.probing) {
                            m.probing = true;
                            due.add(m);
                        }
                    }
                    refresh = discover && !discoveryOff && now - nextRefresh >= 0;
                    // A listing sets the real next refresh; this one stands if it fails.
                    if (refresh) nextRefresh = now + refreshInterval;
                }
                for (MemberState m : due) probe(m);
                if (refresh) refresh();
            }
        }

        /**
         * Dial {@code m} alone and run one statement: success re-admits it
         * (the probe connection joins the idle set), failure ejects it again
         * for twice as long.
         */
        private void probe(MemberState m) {
            Connection c = null;
            boolean ok;
            try {
                c = new Connection(opts, null, java.util.Collections.singletonList(m.endpoint), BACKGROUND_TIMEOUT_MS);
                c.run("SHOW DATABASES", true);
                c.setReadTimeout(0);
                ok = c.isUsable();
            } catch (RuntimeException e) {
                ok = false;
            }
            synchronized (this) {
                m.probing = false;
                if (closed) {
                    ok = false;
                } else if (ok) {
                    m.ejected = false;
                    m.errors = 0;
                    m.resetLatency();
                    m.readmitted = true;
                    m.readmittedAt = System.nanoTime();
                    LOG.log(System.Logger.Level.WARNING, "skaidb pool: re-admitted {0}", m.endpoint);
                    if (members.get(m.endpoint) == m && idle.size() < maxsize) {
                        c.pool = this;
                        c.poolEp = m.endpoint;
                        idle.addLast(c);
                        c = null;
                    }
                } else {
                    m.ejections++;
                    m.ejectedUntil = System.nanoTime() + backoffFor(m);
                }
            }
            if (c != null) c.close();
        }

        // -- discovery --

        /**
         * Run discovery on a freshly dialed connection when the member it
         * reached has not named itself yet (once per member, so seeds given as
         * host names are matched to the endpoints the server reports).
         */
        private void discoverThrough(Connection c) {
            if (!discover) return;
            synchronized (this) {
                if (discoveryOff) return;
                MemberState m = members.get(c.poolEp);
                if (m == null || m.canonical != null) return;
                ensureMaintainer();
            }
            listThrough(c);
        }

        private void refresh() {
            Connection c;
            try {
                c = acquire();
            } catch (SkaidbException e) {
                return;   // nothing reachable now; the next refresh tries again
            }
            try {
                listThrough(c);
            } finally {
                release(c);
            }
        }

        /** Read the members through {@code c} and fold them in. */
        void listThrough(Connection c) {
            java.util.List<Object[]> rows = new ArrayList<>();
            int timeout = c.getReadTimeout();
            try {
                if (timeout == 0 || timeout > BACKGROUND_TIMEOUT_MS) c.setReadTimeout(BACKGROUND_TIMEOUT_MS);
                ResultSet rs = c.query("SHOW ENDPOINTS");
                while (rs.next()) rows.add(new Object[] { rs.getObject(1), rs.getObject(2), rs.getObject(3) });
            } catch (SkaidbException e) {
                // A statement error on a healthy connection: a server that
                // predates the statement. Keep the seeds, stop asking.
                if (e.getCause() == null && c.isUsable()) {
                    synchronized (this) { discoveryOff = true; }
                }
                return;
            } finally {
                c.setReadTimeout(timeout);
            }
            synchronized (this) {
                if (rows.isEmpty()) {
                    // A standalone server: keep the seeds, stop asking.
                    discoveryOff = true;
                    return;
                }
                applyListing(c.poolEp, rows);
                long interval = refreshInterval;
                for (MemberState m : members.values()) {
                    if (m.listed.equals("resyncing") || m.listed.equals("unreachable"))
                        interval = Math.min(interval, REFRESH_NOT_READY_NANOS);
                }
                nextRefresh = System.nanoTime() + interval;
            }
        }

        /** Fold a non-empty {@code SHOW ENDPOINTS} answer (caller holds the monitor). */
        private void applyListing(String dialed, java.util.List<Object[]> rows) {
            Map<String, String> listed = new LinkedHashMap<>();
            for (Object[] row : rows) {
                String endpoint = String.valueOf(row[0]);
                listed.put(endpoint, String.valueOf(row[1]));
                if (Boolean.TRUE.equals(row[2]) || "true".equals(String.valueOf(row[2]))) {
                    MemberState me = members.get(dialed);
                    if (me != null) me.canonical = endpoint;
                }
            }
            // A member reported under the name of one already known (a seed
            // given as a host name) is that member, not a new one.
            Map<String, MemberState> byName = new java.util.HashMap<>();
            for (MemberState m : members.values()) {
                if (m.canonical != null && (!byName.containsKey(m.canonical) || m.seed)) byName.put(m.canonical, m);
            }
            // A duplicate of a seed goes.
            members.values().removeIf(m -> m.canonical != null && byName.get(m.canonical) != m);
            java.util.Set<MemberState> seen = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
            for (Map.Entry<String, String> e : listed.entrySet()) {
                MemberState m = byName.get(e.getKey());
                if (m == null) {
                    String ep = hasPort(e.getKey()) ? e.getKey() : e.getKey() + ":7000";
                    m = members.get(ep);
                    if (m == null) {
                        m = new MemberState(ep, false);
                        members.put(ep, m);
                    }
                    m.canonical = e.getKey();
                }
                String state = e.getValue();
                if (!state.equals("resyncing") && !state.equals("unreachable")) state = "ready";
                if (state.equals("ready") && !m.listed.equals("ready")) {
                    // Back in rotation: measured afresh, like a re-admission.
                    m.resetLatency();
                    m.errors = 0;
                }
                m.listed = state;
                seen.add(m);
            }
            for (java.util.Iterator<MemberState> it = members.values().iterator(); it.hasNext();) {
                MemberState m = it.next();
                if (seen.contains(m) || (m.seed && m.canonical == null)) continue;   // listed, or a seed not identified yet
                if (m.seed) m.listed = "unlisted";   // configured, but no longer a member
                else it.remove();
            }
        }
    }
}
