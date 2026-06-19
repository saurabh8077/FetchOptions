package com.main;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;

import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class DashboardServer {

    private static final String DB_URL = "jdbc:oracle:thin:@//localhost:1521/freepdb1";
    private static final String DB_USER = "system";
    private static final String DB_PASSWORD = "saurabh";

    private static final ObjectMapper mapper = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        int port = 8080;
        HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);

        server.createContext("/", new StaticHandler());
        server.createContext("/api/symbols", new SymbolsHandler());
        server.createContext("/api/expiries", new ExpiriesHandler());
        server.createContext("/api/options", new OptionsHandler());
        server.createContext("/api/stockHistory", new StockHistoryHandler());
        server.createContext("/strangle", new StranglePageHandler());
        server.createContext("/api/strangles", new StranglesHandler());
        
        KiteWebSocketFeed.start();
        server.createContext("/api/liveSubscribe", new LiveSubscribeHandler());
        server.createContext("/api/liveSubscribeBulk", new LiveSubscribeBulkHandler());
        server.createContext("/api/liveData", new LiveDataHandler());
        server.createContext("/api/liveDataBulk", new LiveDataBulkHandler());
        server.createContext("/api/dynamicYields", new DynamicYieldsHandler());
        
        server.createContext("/dynamic", new DynamicPageHandler());

        server.setExecutor(null); // creates a default executor
        server.start();
        System.out.println("Server started on port 8000");
        
        // Start the background 1-minute dynamic options engine
        DynamicYieldEngine.startEngine();
        System.out.println("Open your browser and navigate to: http://localhost:" + port);
    }

    private static Connection getConnection() throws Exception {
        return DriverManager.getConnection(DB_URL, DB_USER, DB_PASSWORD);
    }

    // Parses ?foo=bar&baz=qux into a Map
    private static Map<String, String> parseQuery(String query) {
        if (query == null || query.isEmpty()) return Map.of();
        return java.util.Arrays.stream(query.split("&"))
                .map(p -> p.split("="))
                .filter(a -> a.length == 2)
                .collect(Collectors.toMap(a -> a[0], a -> a[1]));
    }

    private static void sendJson(HttpExchange exchange, String jsonResponse) throws IOException {
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        byte[] bytes = jsonResponse.getBytes();
        exchange.sendResponseHeaders(200, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    static class StaticHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            try {
                File file = new File("src/main/resources/dashboard.html");
                if (!file.exists()) {
                    String response = "404 Not Found. Please ensure dashboard.html is in src/main/resources/";
                    exchange.sendResponseHeaders(404, response.length());
                    try (OutputStream os = exchange.getResponseBody()) {
                        os.write(response.getBytes());
                    }
                    return;
                }

                byte[] html = Files.readAllBytes(file.toPath());
                exchange.getResponseHeaders().set("Content-Type", "text/html");
                exchange.sendResponseHeaders(200, html.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(html);
                }
            } catch (Exception e) {
                e.printStackTrace();
            }
        }
    }

    static class StranglePageHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            try {
                File file = new File("src/main/resources/strangle.html");
                if (!file.exists()) {
                    String response = "404 Not Found. Please ensure strangle.html is in src/main/resources/";
                    exchange.sendResponseHeaders(404, response.length());
                    try (OutputStream os = exchange.getResponseBody()) {
                        os.write(response.getBytes());
                    }
                    return;
                }

                byte[] html = Files.readAllBytes(file.toPath());
                exchange.getResponseHeaders().set("Content-Type", "text/html");
                exchange.sendResponseHeaders(200, html.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(html);
                }
            } catch (Exception e) {
                e.printStackTrace();
            }
        }
    }

    static class DynamicPageHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            try {
                File file = new File("src/main/resources/dynamic_yields.html");
                if (!file.exists()) {
                    String response = "404 Not Found. Please ensure dynamic_yields.html is in src/main/resources/";
                    exchange.sendResponseHeaders(404, response.length());
                    try (OutputStream os = exchange.getResponseBody()) {
                        os.write(response.getBytes());
                    }
                    return;
                }

                byte[] html = Files.readAllBytes(file.toPath());
                exchange.getResponseHeaders().set("Content-Type", "text/html");
                exchange.sendResponseHeaders(200, html.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(html);
                }
            } catch (Exception e) {
                e.printStackTrace();
            }
        }
    }

    static class SymbolsHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            try (Connection conn = getConnection()) {
                String sql = "SELECT DISTINCT SYMBOL FROM NSE_SYMBOLS ORDER BY SYMBOL";
                try (PreparedStatement pstmt = conn.prepareStatement(sql);
                     ResultSet rs = pstmt.executeQuery()) {
                    
                    List<String> symbols = new ArrayList<>();
                    while (rs.next()) {
                        symbols.add(rs.getString("SYMBOL"));
                    }
                    
                    String json = mapper.writeValueAsString(symbols);
                    sendJson(exchange, json);
                }
            } catch (Exception e) {
                e.printStackTrace();
                exchange.sendResponseHeaders(500, -1);
            }
        }
    }

    static class ExpiriesHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            Map<String, String> queryParams = parseQuery(exchange.getRequestURI().getQuery());
            String symbol = queryParams.get("symbol");

            if (symbol == null) {
                exchange.sendResponseHeaders(400, -1);
                return;
            }

            try (Connection conn = getConnection()) {
                // Fetch distinct expiries from the actual data table since we didn't store expiries in a separate table
                String sql = "SELECT DISTINCT FH_EXPIRY_DT FROM NSE_OPTIONS_DATA WHERE FH_SYMBOL = ? ORDER BY FH_EXPIRY_DT";
                try (PreparedStatement pstmt = conn.prepareStatement(sql)) {
                    pstmt.setString(1, symbol);
                    try (ResultSet rs = pstmt.executeQuery()) {
                        List<String> expiries = new ArrayList<>();
                        while (rs.next()) {
                            expiries.add(rs.getString("FH_EXPIRY_DT"));
                        }
                        
                        String json = mapper.writeValueAsString(expiries);
                        sendJson(exchange, json);
                    }
                }
            } catch (Exception e) {
                e.printStackTrace();
                exchange.sendResponseHeaders(500, -1);
            }
        }
    }

    static class OptionsHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            Map<String, String> queryParams = parseQuery(exchange.getRequestURI().getQuery());
            String symbol = queryParams.get("symbol");
            String expiry = queryParams.get("expiry");

            if (symbol == null || expiry == null) {
                exchange.sendResponseHeaders(400, -1);
                return;
            }

            try (Connection conn = getConnection()) {
                String sql = "SELECT FH_STRIKE_PRICE, FH_OPTION_TYPE, FH_OPEN_INT, FH_TOT_TRADED_QTY, FH_CLOSING_PRICE, " +
                             "FH_OPENING_PRICE, FH_TRADE_HIGH_PRICE, FH_TRADE_LOW_PRICE, FH_TIMESTAMP " +
                             "FROM NSE_OPTIONS_DATA " +
                             "WHERE FH_SYMBOL = ? AND FH_EXPIRY_DT = ? " +
                             "AND TO_DATE(FH_TIMESTAMP, 'DD-Mon-YYYY') <= TO_DATE(?, 'DD-Mon-YYYY') " +
                             "AND TO_DATE(FH_TIMESTAMP, 'DD-Mon-YYYY') >= TO_DATE(?, 'DD-Mon-YYYY') - 30 " +
                             "ORDER BY FH_TIMESTAMP_ORDER ASC";
                try (PreparedStatement pstmt = conn.prepareStatement(sql)) {
                    pstmt.setString(1, symbol);
                    pstmt.setString(2, expiry);
                    pstmt.setString(3, expiry);
                    pstmt.setString(4, expiry);
                    try (ResultSet rs = pstmt.executeQuery()) {
                        
                        ArrayNode results = mapper.createArrayNode();
                        
                        while (rs.next()) {
                            ObjectNode row = mapper.createObjectNode();
                            row.put("strike", rs.getDouble("FH_STRIKE_PRICE"));
                            row.put("type", rs.getString("FH_OPTION_TYPE"));
                            row.put("oi", rs.getDouble("FH_OPEN_INT"));
                            row.put("volume", rs.getDouble("FH_TOT_TRADED_QTY"));
                            row.put("price", rs.getDouble("FH_CLOSING_PRICE"));
                            row.put("open", rs.getDouble("FH_OPENING_PRICE"));
                            row.put("high", rs.getDouble("FH_TRADE_HIGH_PRICE"));
                            row.put("low", rs.getDouble("FH_TRADE_LOW_PRICE"));
                            row.put("timestamp", rs.getString("FH_TIMESTAMP"));
                            results.add(row);
                        }
                        
                        String json = mapper.writeValueAsString(results);
                        sendJson(exchange, json);
                    }
                }
            } catch (Exception e) {
                e.printStackTrace();
                exchange.sendResponseHeaders(500, -1);
            }
        }
    }

    static class StockHistoryHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            Map<String, String> queryParams = parseQuery(exchange.getRequestURI().getQuery());
            String symbol = queryParams.get("symbol");
            String expiry = queryParams.get("expiry");

            if (symbol == null) {
                exchange.sendResponseHeaders(400, -1);
                return;
            }

            try (Connection conn = getConnection()) {
                String sql = "SELECT mTIMESTAMP, CH_CLOSING_PRICE, CH_TOT_TRADED_QTY " +
                             "FROM NSE_HISTORICAL_EQUITIES " +
                             "WHERE CH_SYMBOL = ? ";
                
                if (expiry != null && !expiry.isEmpty()) {
                    sql += "AND TO_DATE(mTIMESTAMP, 'DD-Mon-YYYY') <= TO_DATE(?, 'DD-Mon-YYYY') " +
                           "AND TO_DATE(mTIMESTAMP, 'DD-Mon-YYYY') >= TO_DATE(?, 'DD-Mon-YYYY') - 30 ";
                }
                
                sql += "ORDER BY TO_DATE(mTIMESTAMP, 'DD-Mon-YYYY') ASC";
                
                try (PreparedStatement pstmt = conn.prepareStatement(sql)) {
                    pstmt.setString(1, symbol);
                    if (expiry != null && !expiry.isEmpty()) {
                        pstmt.setString(2, expiry);
                        pstmt.setString(3, expiry);
                    }
                    try (ResultSet rs = pstmt.executeQuery()) {
                        
                        ArrayNode results = mapper.createArrayNode();
                        
                        while (rs.next()) {
                            ObjectNode row = mapper.createObjectNode();
                            row.put("timestamp", rs.getString("mTIMESTAMP"));
                            row.put("price", rs.getDouble("CH_CLOSING_PRICE"));
                            row.put("volume", rs.getDouble("CH_TOT_TRADED_QTY"));
                            results.add(row);
                        }
                        
                        String json = mapper.writeValueAsString(results);
                        sendJson(exchange, json);
                    }
                }
            } catch (Exception e) {
                e.printStackTrace();
                exchange.sendResponseHeaders(500, -1);
            }
        }
    }

    static class StranglesHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            try (Connection conn = getConnection()) {
                String sql = "select INSTRUMENT_NAME,PE_TOKEN,CE_TOKEN,CE_PCT,PE_PCT,YIELD_PCT,COMBINED_MARGIN,PE_SAFETY_PROB,SPOT_PRICE,PE_STRIKE,CE_STRIKE,CE_SAFETY_PROB,COMBINED_PREMIUM_AMOUNT,SLAB_PCT,CE_LTP,PE_LTP,TO_CHAR(EXPIRY_DATE, 'DD-Mon-YYYY') as STR_EXPIRY " +
                             "from (select a.*,b.INSTRUMENT_TOKEN pe_token,c.INSTRUMENT_TOKEN ce_token,b.strike pe_strike,c.strike ce_strike,round(((spot_price-(b.strike-pe_ltp))*100/spot_price),2) pe_cutoff,round((((c.strike+ce_ltp)-spot_price)*100/spot_price),2) ce_cutoff,round(PE_LTP*100/(PE_LTP+CE_LTP)) PE_PCT,round(CE_LTP*100/(PE_LTP+CE_LTP)) CE_PCT " +
                             "from TBL_ML_OPTION_STRANGLE_YIELD a,TBL_ML_KITE_INSTRUMENTS b,TBL_ML_KITE_INSTRUMENTS c " +
                             "where a.pe_strike_symbol=b.TRADINGSYMBOL and a.ce_strike_symbol=c.TRADINGSYMBOL and " +
                             "a.date_run>sysdate-4 and PE_LTP>0 and CE_LTP>0 and TOTAL_PERIODS>1000 and expiry_date-sysdate<40) " +
                             "where PE_CUTOFF>SLAB_PCT and CE_CUTOFF>SLAB_PCT  and PE_ACTUAL_PCT- CE_ACTUAL_PCT<1 " +
                             "order by YIELD_PCT DESC";
                
                try (PreparedStatement pstmt = conn.prepareStatement(sql);
                     ResultSet rs = pstmt.executeQuery()) {
                    
                    ArrayNode results = mapper.createArrayNode();
                    
                    while (rs.next()) {
                        ObjectNode row = mapper.createObjectNode();
                        row.put("instrument", rs.getString("INSTRUMENT_NAME"));
                        row.put("ce_pct", rs.getDouble("CE_PCT"));
                        row.put("pe_pct", rs.getDouble("PE_PCT"));
                        row.put("yield_pct", rs.getDouble("YIELD_PCT"));
                        row.put("margin", rs.getDouble("COMBINED_MARGIN"));
                        row.put("pe_safety", rs.getDouble("PE_SAFETY_PROB"));
                        row.put("ce_safety", rs.getDouble("CE_SAFETY_PROB"));
                        row.put("spot", rs.getDouble("SPOT_PRICE"));
                        row.put("pe_strike", rs.getDouble("PE_STRIKE"));
                        row.put("ce_strike", rs.getDouble("CE_STRIKE"));
                        row.put("premium", rs.getDouble("COMBINED_PREMIUM_AMOUNT"));
                        row.put("slab_pct", rs.getDouble("SLAB_PCT"));
                        row.put("ce_ltp", rs.getDouble("CE_LTP"));
                        row.put("pe_ltp", rs.getDouble("PE_LTP"));
                        row.put("pe_token", rs.getInt("PE_TOKEN"));
                        row.put("ce_token", rs.getInt("CE_TOKEN"));
                        row.put("expiry", rs.getString("STR_EXPIRY"));
                        results.add(row);
                    }
                    
                    String json = mapper.writeValueAsString(results);
                    sendJson(exchange, json);
                }
            } catch (Exception e) {
                e.printStackTrace();
                exchange.sendResponseHeaders(500, -1);
            }
        }
    }

    static class LiveSubscribeHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            try {
                String query = exchange.getRequestURI().getQuery();
                if (query != null && query.contains("token=")) {
                    int token = Integer.parseInt(query.split("token=")[1].split("&")[0]);
                    KiteWebSocketFeed.subscribe(token);
                    sendJson(exchange, "{\"status\":\"subscribed\"}");
                } else {
                    exchange.sendResponseHeaders(400, -1);
                }
            } catch (Exception e) {
                e.printStackTrace();
                exchange.sendResponseHeaders(500, -1);
            }
        }
    }

    static class LiveSubscribeBulkHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            try {
                String query = exchange.getRequestURI().getQuery();
                if (query != null && query.contains("tokens=")) {
                    int idx = query.indexOf("tokens=");
                    String tokensStr = query.substring(idx + 7);
                    if (tokensStr.contains("&")) {
                        tokensStr = tokensStr.substring(0, tokensStr.indexOf("&"));
                    }
                    
                    List<Integer> tokens = new ArrayList<>();
                    if (!tokensStr.trim().isEmpty()) {
                        for (String t : tokensStr.split(",")) {
                            if (!t.trim().isEmpty()) {
                                tokens.add(Integer.parseInt(t.trim()));
                            }
                        }
                    }
                    KiteWebSocketFeed.subscribeBulk(tokens);
                    sendJson(exchange, "{\"status\":\"bulk subscribed\"}");
                } else {
                    exchange.sendResponseHeaders(400, -1);
                }
            } catch (Exception e) {
                e.printStackTrace();
                exchange.sendResponseHeaders(500, -1);
            }
        }
    }

    static class LiveDataHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            try {
                String query = exchange.getRequestURI().getQuery();
                if (query != null && query.contains("token=")) {
                    int token = Integer.parseInt(query.split("token=")[1].split("&")[0]);
                    KiteWebSocketFeed.KiteData data = KiteWebSocketFeed.latestData.get(token);
                    if (data != null) {
                        ObjectNode root = mapper.createObjectNode();
                        root.put("token", data.token);
                        root.put("ltp", data.ltp);
                        root.put("volume", data.volume);
                        root.put("open", data.open);
                        root.put("high", data.high);
                        root.put("low", data.low);
                        root.put("close", data.close);
                        
                        ArrayNode bids = mapper.createArrayNode();
                        for (KiteWebSocketFeed.DepthItem bid : data.bids) {
                            ObjectNode bNode = mapper.createObjectNode();
                            bNode.put("qty", bid.qty);
                            bNode.put("price", bid.price);
                            bNode.put("orders", bid.orders);
                            bids.add(bNode);
                        }
                        root.set("bids", bids);
                        
                        ArrayNode asks = mapper.createArrayNode();
                        for (KiteWebSocketFeed.DepthItem ask : data.asks) {
                            ObjectNode aNode = mapper.createObjectNode();
                            aNode.put("qty", ask.qty);
                            aNode.put("price", ask.price);
                            aNode.put("orders", ask.orders);
                            asks.add(aNode);
                        }
                        root.set("asks", asks);
                        
                        sendJson(exchange, mapper.writeValueAsString(root));
                    } else {
                        sendJson(exchange, "{}");
                    }
                } else {
                    exchange.sendResponseHeaders(400, -1);
                }
            } catch (Exception e) {
                e.printStackTrace();
                exchange.sendResponseHeaders(500, -1);
            }
        }
    }

    static class LiveDataBulkHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            try {
                ObjectNode root = mapper.createObjectNode();
                for (Map.Entry<Integer, KiteWebSocketFeed.KiteData> entry : KiteWebSocketFeed.latestData.entrySet()) {
                    ObjectNode dataNode = mapper.createObjectNode();
                    dataNode.put("ltp", entry.getValue().ltp);
                    
                    double bestBid = entry.getValue().bids.isEmpty() ? 0 : entry.getValue().bids.get(0).price;
                    double bestAsk = entry.getValue().asks.isEmpty() ? 0 : entry.getValue().asks.get(0).price;
                    
                    dataNode.put("bid", bestBid);
                    dataNode.put("ask", bestAsk);
                    
                    root.set(String.valueOf(entry.getKey()), dataNode);
                }
                sendJson(exchange, mapper.writeValueAsString(root));
            } catch (Exception e) {
                e.printStackTrace();
                exchange.sendResponseHeaders(500, -1);
            }
        }
    }

    static class DynamicYieldsHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            try {
                String json = mapper.writeValueAsString(DynamicYieldEngine.latestDynamicYields);
                sendJson(exchange, json);
            } catch (Exception e) {
                e.printStackTrace();
                exchange.sendResponseHeaders(500, -1);
            }
        }
    }
}
