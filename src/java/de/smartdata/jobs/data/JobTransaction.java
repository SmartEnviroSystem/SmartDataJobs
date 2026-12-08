package de.smartdata.jobs.data;

import de.ngi.logging.Logger;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.sql.DataSource;

/**
 * Database work of one job run on the current thread: committed when the run
 * succeeds, rolled back when it fails. SmartDataAccessor takes its connections
 * from here while a transaction is open.
 */
public final class JobTransaction {

    private static final ThreadLocal<JobTransaction> CURRENT = new ThreadLocal<>();

    private final Map<String, Connection> connections = new LinkedHashMap<>();
    private boolean ended;

    private JobTransaction() {
    }

    public static JobTransaction begin() {
        JobTransaction leftover = CURRENT.get();
        if (leftover != null) {
            leftover.end(false);
        }
        JobTransaction tx = new JobTransaction();
        CURRENT.set(tx);
        return tx;
    }

    static Connection connection(String jndi, DataSource ds) throws SQLException {
        JobTransaction tx = CURRENT.get();
        if (tx == null || tx.ended) {
            return null;
        }
        Connection con = tx.connections.get(jndi);
        if (con == null) {
            con = ds.getConnection();
            con.setAutoCommit(false);
            tx.connections.put(jndi, con);
        }
        return unclosable(con);
    }

    /**
     * Commits or rolls back and releases the connections.
     *
     * @return null, or the reason why the commit failed
     */
    public String end(boolean commit) {
        if (ended) {
            return null;
        }
        ended = true;
        CURRENT.remove();
        String error = null;
        for (Connection con : connections.values()) {
            try {
                if (commit && error == null) {
                    con.commit();
                } else {
                    con.rollback();
                }
            } catch (SQLException ex) {
                error = "Could not " + (commit ? "commit" : "roll back") + " the job's database changes: " + ex.getLocalizedMessage();
                Logger.log(error);
            } finally {
                try {
                    con.setAutoCommit(true);
                    con.close();
                } catch (SQLException ex) {
                    Logger.log("Could not release a job transaction connection: " + ex.getLocalizedMessage());
                }
            }
        }
        return error;
    }

    private static Connection unclosable(Connection con) {
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                (proxy, method, args) -> {
                    if ("close".equals(method.getName())) {
                        return null;
                    }
                    try {
                        return method.invoke(con, args);
                    } catch (InvocationTargetException ex) {
                        throw ex.getCause();
                    }
                });
    }
}
