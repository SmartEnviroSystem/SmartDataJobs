package de.smartdata.jobs.data;

import de.ngi.logging.Logger;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayDeque;
import java.util.Deque;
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
    private final Deque<Runnable> undo = new ArrayDeque<>();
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

    /** Registers a step that reverses a change outside the database when the job fails. */
    public static void onRollback(Runnable step) {
        JobTransaction tx = CURRENT.get();
        if (tx != null && !tx.ended) {
            tx.undo.push(step);
        }
    }

    static Connection connection(String jndi, DataSource ds) throws SQLException {
        JobTransaction tx = CURRENT.get();
        if (tx == null || tx.ended) {
            return null;
        }
        Connection con = tx.connections.get(jndi);
        if (con == null) {
            con = ds.getConnection();
            try {
                con.setAutoCommit(false);
            } catch (SQLException ex) {
                try {
                    con.close();
                } catch (SQLException closeError) {
                    ex.addSuppressed(closeError);
                }
                throw ex;
            }
            tx.connections.put(jndi, con);
        }
        return unclosable(con);
    }

    /**
     * Commits or rolls back and releases the connections.
     *
     * @return null, or the first commit or rollback failure
     */
    public String end(boolean commit) {
        if (ended) {
            return null;
        }
        ended = true;
        CURRENT.remove();
        String error = null;
        for (Connection con : connections.values()) {
            boolean commitConnection = commit && error == null;
            boolean completed = false;
            try {
                if (commitConnection) {
                    con.commit();
                } else {
                    con.rollback();
                }
                completed = true;
            } catch (SQLException ex) {
                String message = "Could not " + (commitConnection ? "commit" : "roll back") + " the job's database changes: " + ex.getLocalizedMessage();
                Logger.log(message);
                if (error == null) {
                    error = message;
                }
                if (commitConnection) {
                    try {
                        con.rollback();
                        completed = true;
                    } catch (SQLException rollbackError) {
                        Logger.log("Could not roll back after a failed commit: " + rollbackError.getLocalizedMessage());
                    }
                }
            } finally {
                release(con, completed);
            }
        }
        if (!commit || error != null) {
            while (!undo.isEmpty()) {
                try {
                    undo.pop().run();
                } catch (RuntimeException ex) {
                    Logger.log("Could not undo a change of the failed job: " + ex.getLocalizedMessage());
                }
            }
        }
        return error;
    }

    private static void release(Connection con, boolean completed) {
        try {
            if (completed) {
                con.setAutoCommit(true);
            } else {
                // Changing auto-commit could commit an open transaction.
                con.abort(Runnable::run);
            }
        } catch (SQLException ex) {
            Logger.log("Could not reset or abort a job transaction connection: " + ex.getLocalizedMessage());
        } finally {
            try {
                con.close();
            } catch (SQLException ex) {
                Logger.log("Could not release a job transaction connection: " + ex.getLocalizedMessage());
            }
        }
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
