package com.main;



import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.URL;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.SQLException;

/**
 * FetchKiteInstruments
 *
 * Fetches the daily updated list of all tradingsymbols and instruments from Zerodha Kite.
 * Although Kite Web internally uses a highly compressed, delta-encoded JSON (instruments.json),
 * Kite provides an open, flat CSV file mapping containing the exact same tradingsymbols
 * without needing complex decompression.
 *
 * The data is inserted in bulk into TBL_ML_KITE_INSTRUMENTS.
 */
public class FetchKiteInstruments {

    public static DBOracle db = new DBOracle();

    public static void main(String[] args) {
        String csvUrl = "https://api.kite.trade/instruments";
       
        System.out.println("Connecting to " + csvUrl + " to fetch all trading symbols...");
       
        String sql = "INSERT INTO TBL_ML_KITE_INSTRUMENTS "
          + "(INSTRUMENT_TOKEN, EXCHANGE_TOKEN, TRADINGSYMBOL, NAME, LAST_PRICE, "
          + "EXPIRY, STRIKE, TICK_SIZE, LOT_SIZE, INSTRUMENT_TYPE, SEGMENT, EXCHANGE, DATE_RUN) "
          + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, SYSDATE)";
       
        try {
            if (db.conn == null || db.conn.isClosed()) {
                db = new DBOracle();
            }

            // Clear old data for today if we re-run, or optionally truncate table if we only keep latest
            try (PreparedStatement cleanStmt = db.conn.prepareStatement("TRUNCATE TABLE TBL_ML_KITE_INSTRUMENTS")) {
                 cleanStmt.execute();
            } catch (SQLException e) {
                 System.out.println("Note: Could not truncate table (might be new/empty): " + e.getMessage());
            }

            URL url = new URL(csvUrl);
            HttpURLConnection connection = (HttpURLConnection) url.openConnection();
            connection.setRequestMethod("GET");
            connection.setRequestProperty("User-Agent", "Mozilla/5.0");
           
            try (BufferedReader br = new BufferedReader(new InputStreamReader(connection.getInputStream()));
                 PreparedStatement pstmt = db.conn.prepareStatement(sql)) {
                 
                String line = br.readLine(); // Skip CSV header
                if (line == null) {
                    System.err.println("No data returned from API.");
                    return;
                }
               
                int count = 0;
                while ((line = br.readLine()) != null) {
                    // Csv structure: instrument_token,exchange_token,tradingsymbol,name,last_price,expiry,strike,tick_size,lot_size,instrument_type,segment,exchange
                    // Using basic split due to simple CSV formatting from Kite
                    String[] cols = line.split(",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)", -1);
                   
                    if (cols.length < 12) continue;

                    try {
                        long instrumentToken = Long.parseLong(cols[0].trim());
                        String exchangeToken = cols[1].trim();
                        String tradingsymbol = cols[2].replace("\"", "").trim();
                        String name = cols[3].replace("\"", "").trim();
                        double lastPrice = cols[4].isEmpty() ? 0 : Double.parseDouble(cols[4].trim());
                       
                        String expiryStr = cols[5].replace("\"", "").trim();
                        Date expiryDate = null;
                        if (!expiryStr.isEmpty()) {
                            try {
                                expiryDate = Date.valueOf(expiryStr); // Formats like 2026-04-30
                            } catch (Exception ex) {
                                // Ignore unparseable dates
                            }
                        }
                       
                        double strike = cols[6].isEmpty() ? 0 : Double.parseDouble(cols[6].trim());
                        double tickSize = cols[7].isEmpty() ? 0 : Double.parseDouble(cols[7].trim());
                        int lotSize = cols[8].isEmpty() ? 0 : (int)Double.parseDouble(cols[8].trim());
                        String instrumentType = cols[9].replace("\"", "").trim();
                        String segment = cols[10].replace("\"", "").trim();
                        String exchange = cols[11].replace("\"", "").trim();

                        pstmt.setLong(1, instrumentToken);
                        pstmt.setString(2, exchangeToken);
                        pstmt.setString(3, tradingsymbol);
                        pstmt.setString(4, name);
                        pstmt.setDouble(5, lastPrice);
                        pstmt.setDate(6, expiryDate);
                        pstmt.setDouble(7, strike);
                        pstmt.setDouble(8, tickSize);
                        pstmt.setInt(9, lotSize);
                        pstmt.setString(10, instrumentType);
                        pstmt.setString(11, segment);
                        pstmt.setString(12, exchange);

                        pstmt.addBatch();
                        count++;

                        // Execute batch every 5000 rows
                        if (count % 5000 == 0) {
                            pstmt.executeBatch();
                            System.out.println("Inserted " + count + " instruments...");
                        }
                    } catch (Exception e) {
                        System.err.println("Skipping malformed row: " + line);
                    }
                }
               
                // Flush remaining rows
                pstmt.executeBatch();
                System.out.println("SUCCESS: Total " + count + " instruments inserted into TBL_ML_KITE_INSTRUMENTS.");

            }            
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}

