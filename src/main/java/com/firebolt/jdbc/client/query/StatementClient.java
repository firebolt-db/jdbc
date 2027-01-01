package com.firebolt.jdbc.client.query;

import com.firebolt.jdbc.connection.settings.FireboltProperties;
import com.firebolt.jdbc.statement.StatementInfoWrapper;
import java.io.InputStream;
import java.sql.SQLException;
import java.util.Map;

public interface StatementClient {

	/**
	 * The end of an error message if the reply to a statement got lost. Code that replaces the message has to keep it.
	 */
	String MAY_HAVE_RUN = "\nThe reply was lost, so the statement may have run.";

	/**
	 * Post SQL statement
	 */
	InputStream executeSqlStatement(StatementInfoWrapper statementInfoWrapper, FireboltProperties connectionProperties,
									int queryTimeout, boolean isServerAsync) throws SQLException;

	/**
	 * Post SQL statement with files
	 */
	InputStream executeSqlStatementWithFiles(StatementInfoWrapper statementInfoWrapper, FireboltProperties connectionProperties,
											int queryTimeout, boolean isServerAsync, Map<String, byte[]> files) throws SQLException;

	/**
	 * Call endpoint to abort a running SQL statement
	 */
	void abortStatement(String label, FireboltProperties fireboltProperties) throws SQLException;

	boolean isStatementRunning(String statementLabel);
}
