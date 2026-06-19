package com.main;
import java.sql.*;
public class QueryDB {
    public static void main(String[] args) throws Exception {
        Connection conn = DriverManager.getConnection("jdbc:oracle:thin:@//localhost:1521/freepdb1", "system", "saurabh");
        ResultSet rs = conn.createStatement().executeQuery("SELECT FH_TIMESTAMP FROM NSE_OPTIONS_DATA WHERE ROWNUM <= 5");
        while (rs.next()) {
            System.out.println(rs.getString(1));
        }
    }
}
