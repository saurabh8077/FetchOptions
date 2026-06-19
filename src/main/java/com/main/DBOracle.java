package com.main;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;

public class DBOracle {
    public Connection conn;

    public DBOracle() {
        try {
            String DB_URL = "jdbc:oracle:thin:@//localhost:1521/freepdb1";
            String DB_USER = "system";
            String DB_PASSWORD = "saurabh";
            conn = DriverManager.getConnection(DB_URL, DB_USER, DB_PASSWORD);
        } catch (SQLException e) {
            e.printStackTrace();
        }
    }
}
