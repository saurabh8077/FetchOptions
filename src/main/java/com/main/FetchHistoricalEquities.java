package com.main;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.net.CookieManager;
import java.net.CookiePolicy;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;

public class FetchHistoricalEquities {



    // Oracle Database Configuration
    private static final String DB_URL = "jdbc:oracle:thin:@//localhost:1521/freepdb1";
    private static final String DB_USER = "system";
    private static final String DB_PASSWORD = "saurabh";

    private static final String BASE_URL = "https://www.nseindia.com";
    
    private static long lastSessionTime = 0;
    private static final long SESSION_TIMEOUT_MS = 5 * 60 * 1000; // 5 minutes

    public static void main(String[] args) {
        try {
            System.out.println("Initializing HTTP Client and Database Connection...");
            
            CookieManager cookieManager = new CookieManager();
            cookieManager.setCookiePolicy(CookiePolicy.ACCEPT_ALL);

            HttpClient client = HttpClient.newBuilder()
                    .cookieHandler(cookieManager)
                    .connectTimeout(Duration.ofSeconds(20))
                    .build();

            ObjectMapper mapper = new ObjectMapper();

            try (Connection conn = DriverManager.getConnection(DB_URL, DB_USER, DB_PASSWORD)) {
                createTablesIfNotExists(conn);

                // Fetch symbols from the DB
                List<String> symbols = getSymbolsFromDB(conn);
                System.out.println("Total symbols found: " + symbols.size());

                String insertSQL = "INSERT INTO NSE_HISTORICAL_EQUITIES (CH_SYMBOL, CH_SERIES, mTIMESTAMP, " +
                        "CH_PREVIOUS_CLS_PRICE, CH_OPENING_PRICE, CH_TRADE_HIGH_PRICE, CH_TRADE_LOW_PRICE, " +
                        "CH_LAST_TRADED_PRICE, CH_CLOSING_PRICE, VWAP, CH_TOT_TRADED_QTY, CH_TOT_TRADED_VAL, " +
                        "CH_TOTAL_TRADES, CH_TIMESTAMP, COP_DELIV_QTY, COP_DELIV_PERC) " +
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

                DateTimeFormatter formatter = DateTimeFormatter.ofPattern("dd-MM-yyyy");
                LocalDate today = LocalDate.now().minusMonths(6);
                LocalDate month1Ago = today.minusMonths(3);
                LocalDate month4Ago = today.minusMonths(6);

                String[] fromDates = { month1Ago.format(formatter), month4Ago.format(formatter) };
                String[] toDates = { today.format(formatter), month1Ago.format(formatter) };

                try (PreparedStatement pstmt = conn.prepareStatement(insertSQL)) {
                    for (String symbol : symbols) {
                        System.out.println("Processing symbol: " + symbol);
                        
                        for (int i = 0; i < 2; i++) {
                            try {
                                renewSessionIfNeeded(client);

                                String fetchUrl = String.format(
                                        "https://www.nseindia.com/api/historicalOR/generateSecurityWiseHistoricalData?from=%s&to=%s&symbol=%s&type=priceVolumeDeliverable&series=ALL",
                                        fromDates[i], toDates[i], symbol
                                );

                                String jsonResponse = fetchUrl(client, fetchUrl);
                                int inserted = parseAndInsert(mapper, jsonResponse, pstmt);
                                System.out.println("  -> Inserted " + inserted + " records for " + symbol + " (" + fromDates[i] + " to " + toDates[i] + ")");

                                Thread.sleep(1500); // Rate limiting
                            } catch (Exception e) {
                                System.err.println("Error processing symbol " + symbol + " for range " + fromDates[i] + " to " + toDates[i] + ": " + e.getMessage());
                            }
                        }
                    }
                }

                System.out.println("Finished processing all symbols.");
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private static List<String> getSymbolsFromDB(Connection conn) {
        List<String> symbols = new ArrayList<>();
        // Fallback default symbol if table is empty
        String sql = "SELECT DISTINCT SYMBOL FROM NSE_SYMBOLS ORDER BY SYMBOL";
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                symbols.add(rs.getString("SYMBOL"));
            }
        } catch (Exception e) {
            System.err.println("Failed to fetch symbols from DB: " + e.getMessage());
        }
        
        if (symbols.isEmpty()) {
            symbols.add("INFY");
        }
        return symbols;
    }

    private static void renewSessionIfNeeded(HttpClient client) {
        long now = System.currentTimeMillis();
        if (now - lastSessionTime > SESSION_TIMEOUT_MS) {
            try {
                System.out.println("Renewing NSE session cookies...");
                HttpRequest baseReq = HttpRequest.newBuilder()
                        .uri(URI.create(BASE_URL))
                        .header("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36")
                        .header("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8")
                        .header("Accept-Language", "en-US,en;q=0.9")
                        .GET()
                        .build();
                client.send(baseReq, HttpResponse.BodyHandlers.ofString());
                lastSessionTime = System.currentTimeMillis();
                Thread.sleep(2000);
            } catch (Exception e) {
                System.err.println("Failed to renew session: " + e.getMessage());
            }
        }
    }

    private static String fetchUrl(HttpClient client, String url) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .header("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36")
                .header("Accept", "*/*")
                .header("Accept-Language", "en-US,en;q=0.9")
                .header("sec-ch-ua", "\"Google Chrome\";v=\"135\", \"Not-A.Brand\";v=\"8\", \"Chromium\";v=\"135\"")
                .header("sec-ch-ua-mobile", "?0")
                .header("sec-ch-ua-platform", "\"Windows\"")
                .header("sec-fetch-dest", "empty")
                .header("sec-fetch-mode", "cors")
                .header("sec-fetch-site", "same-origin")
                .header("referrer", "https://www.nseindia.com/report-detail/eq_security")
                .GET()
                .build();
        
        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
        
        if (response.statusCode() != 200) {
            throw new RuntimeException("HTTP Status " + response.statusCode());
        }
        return response.body();
    }

    private static int parseAndInsert(ObjectMapper mapper, String jsonStr, PreparedStatement pstmt) throws Exception {
        int inserted = 0;
        JsonNode rootNode = mapper.readTree(jsonStr);
        JsonNode dataNode = rootNode.get("data");

        if (dataNode != null && dataNode.isArray()) {
            for (JsonNode item : dataNode) {
                pstmt.setString(1, getText(item, "CH_SYMBOL"));
                pstmt.setString(2, getText(item, "CH_SERIES"));
                pstmt.setString(3, getText(item, "mTIMESTAMP"));
                pstmt.setObject(4, getDouble(item, "CH_PREVIOUS_CLS_PRICE"));
                pstmt.setObject(5, getDouble(item, "CH_OPENING_PRICE"));
                pstmt.setObject(6, getDouble(item, "CH_TRADE_HIGH_PRICE"));
                pstmt.setObject(7, getDouble(item, "CH_TRADE_LOW_PRICE"));
                pstmt.setObject(8, getDouble(item, "CH_LAST_TRADED_PRICE"));
                pstmt.setObject(9, getDouble(item, "CH_CLOSING_PRICE"));
                pstmt.setObject(10, getDouble(item, "VWAP"));
                pstmt.setObject(11, getDouble(item, "CH_TOT_TRADED_QTY"));
                pstmt.setObject(12, getDouble(item, "CH_TOT_TRADED_VAL"));
                pstmt.setObject(13, getDouble(item, "CH_TOTAL_TRADES"));
                pstmt.setString(14, getText(item, "CH_TIMESTAMP"));
                pstmt.setObject(15, getDouble(item, "COP_DELIV_QTY"));
                pstmt.setObject(16, getDouble(item, "COP_DELIV_PERC"));

                try {
                    pstmt.executeUpdate();
                    inserted++;
                } catch (Exception e) {
                    // Ignore constraint violations for existing records
                }
            }
        }
        return inserted;
    }

    private static String getText(JsonNode node, String field) {
        if (node.has(field) && !node.get(field).isNull()) {
            return node.get(field).asText();
        }
        return null;
    }

    private static Double getDouble(JsonNode node, String field) {
        if (node.has(field) && !node.get(field).isNull()) {
            try {
                return Double.parseDouble(node.get(field).asText());
            } catch (NumberFormatException e) {
                return null;
            }
        }
        return null;
    }

    private static void createTablesIfNotExists(Connection conn) {
        String createTableSQL = "CREATE TABLE NSE_HISTORICAL_EQUITIES (" +
                "CH_SYMBOL VARCHAR2(50), " +
                "CH_SERIES VARCHAR2(10), " +
                "mTIMESTAMP VARCHAR2(20), " +
                "CH_PREVIOUS_CLS_PRICE NUMBER, " +
                "CH_OPENING_PRICE NUMBER, " +
                "CH_TRADE_HIGH_PRICE NUMBER, " +
                "CH_TRADE_LOW_PRICE NUMBER, " +
                "CH_LAST_TRADED_PRICE NUMBER, " +
                "CH_CLOSING_PRICE NUMBER, " +
                "VWAP NUMBER, " +
                "CH_TOT_TRADED_QTY NUMBER, " +
                "CH_TOT_TRADED_VAL NUMBER, " +
                "CH_TOTAL_TRADES NUMBER, " +
                "CH_TIMESTAMP VARCHAR2(50), " +
                "COP_DELIV_QTY NUMBER, " +
                "COP_DELIV_PERC NUMBER, " +
                "CONSTRAINT PK_NSE_HIST_EQ PRIMARY KEY (CH_SYMBOL, mTIMESTAMP))";

        try (Statement stmt = conn.createStatement()) {
            stmt.execute(createTableSQL);
            System.out.println("Table NSE_HISTORICAL_EQUITIES created.");
        } catch (Exception e) {
            if (e.getMessage() != null && e.getMessage().contains("name is already used")) {
                System.out.println("Table NSE_HISTORICAL_EQUITIES already exists.");
            } else {
                System.out.println("Warning while creating table: " + e.getMessage());
            }
        }
    }
}
