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
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class FetchOptionsData {

    private static final String YEAR = "2025";
    private static final String FROM_DATE = "01-06-2025";
    private static final String TO_DATE = "31-12-2025";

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

                // Ensure session is active
                renewSessionIfNeeded(client);

                // Step 1: Fetch all symbols
                System.out.println("Fetching symbols from underlying-information...");
                List<String> symbols = fetchSymbols(client, mapper, conn);
                System.out.println("Total symbols found: " + symbols.size());

                Set<String> alreadyFetchedSymbols = new HashSet<>();
                try (Statement stmt = conn.createStatement();
                     ResultSet rs = stmt.executeQuery("SELECT DISTINCT FH_SYMBOL FROM NSE_OPTIONS_DATA WHERE FH_SYMBOL IS NOT NULL")) {
                    while (rs.next()) {
                        alreadyFetchedSymbols.add(rs.getString(1));
                    }
                } catch (Exception e) {
                    System.out.println("Could not fetch already processed symbols: " + e.getMessage());
                }
                System.out.println("Total symbols already fetched: " + alreadyFetchedSymbols.size());

                String insertSQL = "INSERT INTO NSE_OPTIONS_DATA (FH_INSTRUMENT, FH_SYMBOL, FH_EXPIRY_DT, FH_STRIKE_PRICE, " +
                        "FH_OPTION_TYPE, FH_MARKET_TYPE, FH_OPENING_PRICE, FH_TRADE_HIGH_PRICE, FH_TRADE_LOW_PRICE, " +
                        "FH_CLOSING_PRICE, FH_LAST_TRADED_PRICE, FH_PREV_CLS, FH_SETTLE_PRICE, FH_TOT_TRADED_QTY, " +
                        "FH_TOT_TRADED_VAL, FH_OPEN_INT, FH_CHANGE_IN_OI, FH_MARKET_LOT, FH_TIMESTAMP, " +
                        "FH_TIMESTAMP_ORDER, FH_UNDERLYING_VALUE, CALCULATED_PREMIUM_VAL) " +
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
                
                try (PreparedStatement pstmt = conn.prepareStatement(insertSQL)) {
                    
                    int totalInserted = 0;

                    // Step 2: Loop through each symbol
                    for (String symbol : symbols) {
                        if (alreadyFetchedSymbols.contains(symbol)) {
                            System.out.println("Skipping already fetched symbol: " + symbol);
                           // continue;
                        }

                        try {
                            System.out.println("Processing symbol: " + symbol);
                            renewSessionIfNeeded(client);

                            // Fetch expiry dates for the symbol
                            List<String> expiryDates = fetchExpiryDates(client, mapper, symbol);
                            System.out.println("  Found " + expiryDates.size() + " expiry dates for " + symbol);
                            Thread.sleep(1000);

                            // Step 3: Loop through each expiry date
                            for (String expiryDate : expiryDates) {
                                System.out.println("    Processing expiry date: " + expiryDate);
                                renewSessionIfNeeded(client);

                                // Fetch unique strikes
                                String fetchStrikesUrl = String.format(
                                        "https://www.nseindia.com/api/historicalOR/foCPV?from=%s&to=%s&instrumentType=OPTSTK&symbol=%s&year=%s&expiryDate=%s&optionType=PE",
                                        FROM_DATE, TO_DATE, symbol, YEAR, expiryDate
                                );

                                String strikesJsonStr = fetchUrl(client, fetchStrikesUrl);
                                Set<Double> strikes = extractStrikes(mapper, strikesJsonStr);
                                System.out.println("      Found " + strikes.size() + " strikes.");
                                Thread.sleep(1000);

                                // Step 4: Loop through each strike
                                for (Double strike : strikes) {
                                    System.out.println("        Fetching CE & PE for strike: " + strike);
                                    renewSessionIfNeeded(client);

                                    String ceUrl = String.format(
                                            "https://www.nseindia.com/api/historicalOR/foCPV?from=%s&to=%s&instrumentType=OPTSTK&symbol=%s&year=%s&expiryDate=%s&optionType=CE&strikePrice=%s",
                                            FROM_DATE, TO_DATE, symbol, YEAR, expiryDate, String.format("%.2f", strike)
                                    );
                                    String peUrl = String.format(
                                            "https://www.nseindia.com/api/historicalOR/foCPV?from=%s&to=%s&instrumentType=OPTSTK&symbol=%s&year=%s&expiryDate=%s&optionType=PE&strikePrice=%s",
                                            FROM_DATE, TO_DATE, symbol, YEAR, expiryDate, String.format("%.2f", strike)
                                    );

                                    // Fetch CE
                                    try {
                                        String ceJsonStr = fetchUrl(client, ceUrl);
                                        totalInserted += parseAndInsert(mapper, ceJsonStr, pstmt);
                                    } catch (Exception e) {
                                        System.err.println("        Failed to fetch CE for strike " + strike + ": " + e.getMessage());
                                    }
                                    Thread.sleep(1000);

                                    // Fetch PE
                                    try {
                                        String peJsonStr = fetchUrl(client, peUrl);
                                        totalInserted += parseAndInsert(mapper, peJsonStr, pstmt);
                                    } catch (Exception e) {
                                        System.err.println("        Failed to fetch PE for strike " + strike + ": " + e.getMessage());
                                    }
                                    Thread.sleep(1000);
                                }
                            }
                        } catch (Exception e) {
                            System.err.println("Error processing symbol " + symbol + ": " + e.getMessage());
                        }
                    }

                    System.out.println("Successfully inserted " + totalInserted + " options records into Oracle DB.");
                }

            }
        } catch (Exception e) {
            e.printStackTrace();
        }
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
                .header("referrer", "https://www.nseindia.com/products-services/equity-derivatives-list-underlyings-information")
                .GET()
                .build();
        
        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
        
        if (response.statusCode() != 200) {
            throw new RuntimeException("HTTP Status " + response.statusCode());
        }
        return response.body();
    }

    private static List<String> fetchSymbols(HttpClient client, ObjectMapper mapper, Connection conn) throws Exception {
        String url = "https://www.nseindia.com/api/underlying-information";
        String jsonStr = fetchUrl(client, url);
        
        List<String> symbols = new ArrayList<>();
        JsonNode rootNode = mapper.readTree(jsonStr);
        JsonNode dataNode = rootNode.get("data");

        if (dataNode != null && dataNode.has("UnderlyingList")) {
            JsonNode underlyingList = dataNode.get("UnderlyingList");
            if (underlyingList.isArray()) {
                String insertSymbolSQL = "INSERT INTO NSE_SYMBOLS (SYMBOL, UNDERLYING) VALUES (?, ?)";
                try (PreparedStatement pstmt = conn.prepareStatement(insertSymbolSQL)) {
                    for (JsonNode item : underlyingList) {
                        String symbol = getText(item, "symbol");
                        if (symbol == null) continue;
                        
                        String underlying = getText(item, "underlying");
                        if (underlying == null) underlying = getText(item, "companyName");
                        
                        symbols.add(symbol);
                        
                        try {
                            pstmt.setString(1, symbol);
                            pstmt.setString(2, underlying);
                            pstmt.executeUpdate();
                        } catch (Exception e) {
                            // ignore duplicate key exceptions
                        }
                    }
                }
            }
        } else {
             System.err.println("DEBUG: Could not parse symbols. UnderlyingList not found.");
        }
        return symbols;
    }

    private static List<String> fetchExpiryDates(HttpClient client, ObjectMapper mapper, String symbol) throws Exception {
        String url = String.format("https://www.nseindia.com/api/historicalOR/meta/foCPV/expireDts?instrument=OPTSTK&symbol=%s&year=%s", symbol, YEAR);
        String jsonStr = fetchUrl(client, url);
        
        List<String> expiries = new ArrayList<>();
        JsonNode rootNode = mapper.readTree(jsonStr);
        
        if (rootNode.isArray()) {
            for (JsonNode item : rootNode) {
                expiries.add(item.asText());
            }
        } else if (rootNode.has("expiresDts") && rootNode.get("expiresDts").isArray()) {
            for (JsonNode item : rootNode.get("expiresDts")) {
                expiries.add(item.asText());
            }
        } else if (rootNode.has("data") && rootNode.get("data").isArray()) {
            for (JsonNode item : rootNode.get("data")) {
                expiries.add(item.asText());
            }
        } else {
            System.err.println("Unexpected expiry date JSON structure: " + jsonStr);
        }
        return expiries;
    }

    private static Set<Double> extractStrikes(ObjectMapper mapper, String jsonStr) throws Exception {
        Set<Double> strikes = new HashSet<>();
        JsonNode rootNode = mapper.readTree(jsonStr);
        JsonNode dataNode = rootNode.get("data");

        if (dataNode != null && dataNode.isArray()) {
            for (JsonNode item : dataNode) {
                if (item.has("FH_STRIKE_PRICE") && !item.get("FH_STRIKE_PRICE").isNull()) {
                    strikes.add(item.get("FH_STRIKE_PRICE").asDouble());
                }
            }
        }
        return strikes;
    }

    private static int parseAndInsert(ObjectMapper mapper, String jsonStr, PreparedStatement pstmt) throws Exception {
        int inserted = 0;
        JsonNode rootNode = mapper.readTree(jsonStr);
        JsonNode dataNode = rootNode.get("data");

        if (dataNode != null && dataNode.isArray()) {
            for (JsonNode item : dataNode) {
                pstmt.setString(1, getText(item, "FH_INSTRUMENT"));
                pstmt.setString(2, getText(item, "FH_SYMBOL"));
                pstmt.setString(3, getText(item, "FH_EXPIRY_DT"));
                pstmt.setObject(4, getDouble(item, "FH_STRIKE_PRICE"));
                pstmt.setString(5, getText(item, "FH_OPTION_TYPE"));
                pstmt.setString(6, getText(item, "FH_MARKET_TYPE"));
                pstmt.setObject(7, getDouble(item, "FH_OPENING_PRICE"));
                pstmt.setObject(8, getDouble(item, "FH_TRADE_HIGH_PRICE"));
                pstmt.setObject(9, getDouble(item, "FH_TRADE_LOW_PRICE"));
                pstmt.setObject(10, getDouble(item, "FH_CLOSING_PRICE"));
                pstmt.setObject(11, getDouble(item, "FH_LAST_TRADED_PRICE"));
                pstmt.setObject(12, getDouble(item, "FH_PREV_CLS"));
                pstmt.setObject(13, getDouble(item, "FH_SETTLE_PRICE"));
                pstmt.setObject(14, getDouble(item, "FH_TOT_TRADED_QTY"));
                pstmt.setObject(15, getDouble(item, "FH_TOT_TRADED_VAL"));
                pstmt.setObject(16, getDouble(item, "FH_OPEN_INT"));
                pstmt.setObject(17, getDouble(item, "FH_CHANGE_IN_OI"));
                pstmt.setObject(18, getDouble(item, "FH_MARKET_LOT"));
                pstmt.setString(19, getText(item, "FH_TIMESTAMP"));
                pstmt.setString(20, getText(item, "FH_TIMESTAMP_ORDER"));
                pstmt.setObject(21, getDouble(item, "FH_UNDERLYING_VALUE"));
                pstmt.setObject(22, getDouble(item, "CALCULATED_PREMIUM_VAL"));

                pstmt.executeUpdate();
                inserted++;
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
        // Table 1: NSE_SYMBOLS
        String createSymbolsTableSQL = "CREATE TABLE NSE_SYMBOLS (" +
                "SYMBOL VARCHAR2(50) PRIMARY KEY, " +
                "UNDERLYING VARCHAR2(200))";

        try (Statement stmt = conn.createStatement()) {
            stmt.execute(createSymbolsTableSQL);
            System.out.println("Table NSE_SYMBOLS created.");
        } catch (Exception e) {
            if (e.getMessage() != null && e.getMessage().contains("name is already used")) {
                System.out.println("Table NSE_SYMBOLS already exists.");
            } else {
                System.out.println("Warning while creating NSE_SYMBOLS table: " + e.getMessage());
            }
        }

        // Table 2: NSE_OPTIONS_DATA
        String createOptionsTableSQL = "CREATE TABLE NSE_OPTIONS_DATA (" +
                "FH_INSTRUMENT VARCHAR2(50), " +
                "FH_SYMBOL VARCHAR2(50), " +
                "FH_EXPIRY_DT VARCHAR2(50), " +
                "FH_STRIKE_PRICE NUMBER, " +
                "FH_OPTION_TYPE VARCHAR2(10), " +
                "FH_MARKET_TYPE VARCHAR2(10), " +
                "FH_OPENING_PRICE NUMBER, " +
                "FH_TRADE_HIGH_PRICE NUMBER, " +
                "FH_TRADE_LOW_PRICE NUMBER, " +
                "FH_CLOSING_PRICE NUMBER, " +
                "FH_LAST_TRADED_PRICE NUMBER, " +
                "FH_PREV_CLS NUMBER, " +
                "FH_SETTLE_PRICE NUMBER, " +
                "FH_TOT_TRADED_QTY NUMBER, " +
                "FH_TOT_TRADED_VAL NUMBER, " +
                "FH_OPEN_INT NUMBER, " +
                "FH_CHANGE_IN_OI NUMBER, " +
                "FH_MARKET_LOT NUMBER, " +
                "FH_TIMESTAMP VARCHAR2(50), " +
                "FH_TIMESTAMP_ORDER VARCHAR2(100), " +
                "FH_UNDERLYING_VALUE NUMBER, " +
                "CALCULATED_PREMIUM_VAL NUMBER)";

        try (Statement stmt = conn.createStatement()) {
            stmt.execute(createOptionsTableSQL);
            System.out.println("Table NSE_OPTIONS_DATA created.");
        } catch (Exception e) {
            if (e.getMessage() != null && e.getMessage().contains("name is already used")) {
                System.out.println("Table NSE_OPTIONS_DATA already exists.");
            } else {
                System.out.println("Warning while creating NSE_OPTIONS_DATA table: " + e.getMessage());
            }
        }
    }
}
