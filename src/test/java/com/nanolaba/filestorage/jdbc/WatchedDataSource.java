package com.nanolaba.filestorage.jdbc;

import org.springframework.jdbc.datasource.DelegatingDataSource;

import javax.sql.DataSource;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Notes the calls that change or end a transaction, runs a hook before each and counts the open connections. It can
 * give connections with autocommit off, and refuse everything after a failed statement of a transaction until a
 * rollback, as PostgreSQL does and H2 doesn't.
 */
final class WatchedDataSource extends DelegatingDataSource {

    interface Hook {
        void before(String call) throws SQLException;
    }

    private static final Set<String> ENDS_OF_TRANSACTIONS =
            Set.of("commit", "rollback", "setSavepoint", "releaseSavepoint");

    /** The first word of every executed statement, {@code commit}, {@code rollback}, {@code setSavepoint}... */
    final List<String> calls = new CopyOnWriteArrayList<>();
    final AtomicInteger open = new AtomicInteger();
    volatile Hook hook = call -> {
    };
    volatile boolean autoCommit = true;
    volatile boolean failureAbortsTransaction;

    WatchedDataSource(DataSource target) {
        super(target);
    }

    @Override
    public Connection getConnection() throws SQLException {
        Connection connection = super.getConnection();
        connection.setAutoCommit(autoCommit);
        open.incrementAndGet();
        return proxy(Connection.class, new ConnectionHandler(connection));
    }

    private void note(String call) throws SQLException {
        calls.add(call);
        hook.before(call);
    }

    private final class ConnectionHandler implements InvocationHandler {

        private final Connection connection;
        private boolean aborted;

        ConnectionHandler(Connection connection) {
            this.connection = connection;
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
            String name = method.getName();
            if (name.equals("close") && !connection.isClosed()) {
                open.decrementAndGet();
            }
            if (ENDS_OF_TRANSACTIONS.contains(name)) {
                note(name);
            }
            if (name.equals("rollback")) {
                aborted = false;
            }
            Object result = call(connection, method, args);
            if (name.equals("prepareStatement")) {
                String sql = (String) args[0];
                return proxy(PreparedStatement.class, (p, m, a) -> execute((PreparedStatement) result, sql, m, a));
            }
            return result;
        }

        private Object execute(PreparedStatement statement, String sql, Method method, Object[] args) throws Throwable {
            if (!method.getName().startsWith("execute")) {
                return call(statement, method, args);
            }
            if (aborted) {
                throw new SQLException("current transaction is aborted", "25P02");
            }
            try {
                note(sql.substring(0, sql.indexOf(' ')));
                return call(statement, method, args);
            } catch (SQLException e) {
                aborted = failureAbortsTransaction && !connection.getAutoCommit();
                throw e;
            }
        }
    }

    private static Object call(Object target, Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(WatchedDataSource.class.getClassLoader(), new Class<?>[]{type}, handler));
    }
}
