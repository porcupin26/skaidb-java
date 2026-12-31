package com.skaidb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import org.junit.jupiter.api.Test;

class ServerCodeTest {
    @Test void serverCodes() throws java.io.IOException {
        String dir = System.getenv().getOrDefault("SKAIDB_CONFORMANCE", "conformance");
        for (String row : java.nio.file.Files.readAllLines(java.nio.file.Path.of(dir, "errors.tsv"))) {
            String[] fields = row.split("\t");
            assertEquals("-".equals(fields[0]) ? null : fields[0], Skaidb.serverError(fields[1]).serverCode(), fields[1]);
        }
    }
}
