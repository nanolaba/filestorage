package com.nanolaba.filestorage.examples;

import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.memory.MemoryStorage;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A file that follows a database transaction, as the README shows it. The connection is a stand-in that records
 * what is done with it.
 */
class StagedSaveExample {

    private final IStorage storage = new MemoryStorage();
    private final List<String> calls = new ArrayList<>();

    // nrg:begin:stage
    void attach(Connection connection, long documentId, long fileId, InputStream upload) throws Exception {
        try (StagedSave staged = storage.stage(fileId, upload)) {   // written, not shown yet
            try (PreparedStatement insert = connection.prepareStatement(
                    "insert into attachment (document_id, file_id, sha256) values (?, ?, ?)")) {
                insert.setLong(1, documentId);
                insert.setLong(2, fileId);
                insert.setString(3, staged.getResult().getSha256());
                insert.executeUpdate();
            }
            connection.commit();
            staged.commit();                                        // the file appears
        }                                                           // or, after a failure, is thrown away
    }
    // nrg:end:stage

    @Test
    void theFileAppearsAfterTheCommit() throws Exception {
        attach(connection(false), 1L, 10L, input("scan"));

        assertEquals(List.of("prepareStatement", "setLong", "setLong", "setString", "executeUpdate", "close",
                "commit"), calls);
        assertTrue(storage.isExists(10L));
    }

    @Test
    void aFailedInsertLeavesNoFile() throws Exception {
        assertThrows(SQLException.class, () -> attach(connection(true), 1L, 10L, input("scan")));

        assertFalse(calls.contains("commit"));
        assertFalse(storage.isExists(10L));
    }

    private static InputStream input(String text) {
        return new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8));
    }

    private Connection connection(boolean insertFails) {
        PreparedStatement statement = (PreparedStatement) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{PreparedStatement.class}, (proxy, method, args) -> {
                    calls.add(method.getName());
                    if (insertFails && method.getName().equals("executeUpdate")) {
                        throw new SQLException("duplicate key");
                    }
                    return method.getReturnType() == int.class ? 1 : null;
                });
        return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{Connection.class},
                (proxy, method, args) -> {
                    calls.add(method.getName());
                    return method.getName().equals("prepareStatement") ? statement : null;
                });
    }
}
