package com.skaidb.jdbc;

import com.skaidb.Skaidb;
import java.sql.SQLException;
import java.sql.SQLTransientException;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class ServerCodeTest {
    @Test void uncertainWritesAreNotTransient() {
        for (String message : new String[]{"CAS outcome unknown: x", "COMMIT outcome unknown: x",
                                          "CAS partial outcome: x", "CAS applied; replicated to 2/3", "write quorum not met: 1/2"}) {
            SQLException e = Errors.map(new Skaidb.SkaidbException("cluster error: " + message));
            assertEquals("XX000", e.getSQLState());
            assertFalse(e instanceof SQLTransientException);
        }
        for (String message : new String[]{"read quorum not met: x", "the search index is behind on b", "resyncing: x", "CAS unavailable (not applied; safe to retry)"}) {
            assertTrue(Errors.map(new Skaidb.SkaidbException("cluster error: " + message)) instanceof SQLTransientException);
        }
    }
}
