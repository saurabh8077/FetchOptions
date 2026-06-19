package com.main;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.*;
import java.util.concurrent.*;
import org.json.JSONArray;
import org.json.JSONObject;
import org.jsoup.Jsoup;

public class DynamicYieldEngine {

    // Auth Tokens (Mirroring CalculateOptionSellingProbability)
    private static final String AUTH_TOKEN = "enctoken R9lL9zrzoE0yOfRowX7Vuc5mjnmUVde2xBJG+LjBEtExIM2MOifq/JhOHCGMuOFbwki0auiJU2bqnstFV3bePZTdn1t1/Ht7TvxE/fvRtmPd7fsdCqQRHw==";
    private static final String APP_UUID   = "21da7cf8-1a69-485e-8130-07345d4e7fbb";

    public static class DynamicYieldRecord {
        public String instrument;
        public double spotPrice;
        public String expiry;
        
        public int ceToken;
        public double ceStrike;
        public double ceLtp;
        public double ceMargin;
        public double ceYield;
        
        public int peToken;
        public double peStrike;
        public double peLtp;
        public double peMargin;
        public double peYield;
        
        public double combinedMargin;
        public double combinedYield;
    }

    public static List<DynamicYieldRecord> latestDynamicYields = new ArrayList<>();
    
    // Cache to prevent spamming Zerodha Margin API
    private static Map<Integer, Double> singleMarginCache = new ConcurrentHashMap<>();
    private static Map<String, Double> combinedMarginCache = new ConcurrentHashMap<>();

    public static void startEngine() {
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        scheduler.scheduleAtFixedRate(() -> {
            try {
                System.out.println("[DynamicYieldEngine] Starting 1-Minute Cycle...");
                runCycle();
            } catch (Exception e) {
                e.printStackTrace();
            }
        }, 0, 1, TimeUnit.MINUTES);
    }

    private static void runCycle() throws Exception {
        DBOracle db = new DBOracle();
        if (db.conn == null) return;

        // 1. Get all underlying tokens and their LAST_PRICE (Spot Price) directly from DB
        Map<String, Integer> underlyingTokens = new HashMap<>();
        Map<String, Double> spotPrices = new HashMap<>();
        
        String sqlUnderlying = "SELECT NAME, INSTRUMENT_TOKEN, LAST_PRICE FROM TBL_ML_KITE_INSTRUMENTS " +
                               "WHERE STRIKE = 0 AND SEGMENT IN ('INDICES', 'NSE') " +
                               "ORDER BY CASE WHEN SEGMENT='INDICES' THEN 1 ELSE 2 END ASC";
                               
        try (PreparedStatement stmt = db.conn.prepareStatement(sqlUnderlying);
             ResultSet rs = stmt.executeQuery()) {
            while (rs.next()) {
                String name = rs.getString("NAME");
                if (name != null && !underlyingTokens.containsKey(name)) {
                    underlyingTokens.put(name, rs.getInt("INSTRUMENT_TOKEN"));
                    spotPrices.put(name, rs.getDouble("LAST_PRICE"));
                }
            }
        }

        System.out.println("[DynamicYieldEngine] Step 1: Found " + underlyingTokens.size() + " underlyings with Spot Prices from DB.");
        
        List<OptionContract> allCandidates = new ArrayList<>();
        Set<Integer> tokensToSub = new HashSet<>(underlyingTokens.values()); // Keep underlyings subbed for live updates later

        // 2. Find 15% to 25% OTM Candidates for each stock using DB Spot Price
        for (Map.Entry<String, Double> entry : spotPrices.entrySet()) {
            String stock = entry.getKey();
            double spot = entry.getValue();
            if (spot <= 0) continue;
            
            // CE 15% to 25% (Spot * 1.15 to Spot * 1.25)
            allCandidates.addAll(getCandidateOptions(db.conn, stock, "CE", spot * 1.15, spot * 1.25));
            // PE 15% to 25% (Spot * 0.75 to Spot * 0.85)
            allCandidates.addAll(getCandidateOptions(db.conn, stock, "PE", spot * 0.75, spot * 0.85));
        }

        // 3. Subscribe to all candidates simultaneously to fetch Live Volume & LTP
        System.out.println("[DynamicYieldEngine] Step 2: Generated " + allCandidates.size() + " candidate options in the 15-25% range. Bulk subscribing to fetch Volumes...");
        for (OptionContract oc : allCandidates) {
            tokensToSub.add(oc.token);
        }
        KiteWebSocketFeed.subscribeBulk(new ArrayList<>(tokensToSub));
        System.out.println("[DynamicYieldEngine] Waiting 4 seconds for candidate volumes to stream...");
        Thread.sleep(4000);

        // 4. Filter candidates (Volume > 0) and pick the farthest OTM per stock
        Map<String, OptionContract> selectedCE = new HashMap<>();
        Map<String, OptionContract> selectedPE = new HashMap<>();

        int passedVolumeFilter = 0;
        for (OptionContract oc : allCandidates) {
            KiteWebSocketFeed.KiteData liveData = KiteWebSocketFeed.latestData.get(oc.token);
            if (liveData == null || liveData.volume <= 0 || liveData.ltp <= 0) {
                // Uncomment to debug why specific strikes fail:
                // System.out.println("  -> Dropped " + oc.tradingsymbol + " | DataNull=" + (liveData==null) + " | Vol=" + (liveData!=null ? liveData.volume : 0) + " | LTP=" + (liveData!=null ? liveData.ltp : 0));
                continue; // Must have volume and valid LTP
            }
            passedVolumeFilter++;
            
            if (oc.type.equals("CE")) {
                OptionContract current = selectedCE.get(oc.symbol);
                if (current == null || oc.strike > current.strike) {
                    selectedCE.put(oc.symbol, oc);
                }
            } else {
                OptionContract current = selectedPE.get(oc.symbol);
                if (current == null || oc.strike < current.strike) {
                    selectedPE.put(oc.symbol, oc);
                }
            }
        }
        System.out.println("[DynamicYieldEngine] Step 3: Out of " + allCandidates.size() + " candidates, exactly " + passedVolumeFilter + " passed the 'volume > 0' requirement.");

        // 5. Calculate Yields
        List<DynamicYieldRecord> newRecords = new ArrayList<>();
        Set<Integer> finalTokens = new HashSet<>(underlyingTokens.values()); // Keep underlyings subscribed

        for (String stock : underlyingTokens.keySet()) {
            OptionContract ce = selectedCE.get(stock);
            OptionContract pe = selectedPE.get(stock);
            if (ce == null || pe == null) continue; // Need both legs
            
            KiteWebSocketFeed.KiteData ceData = KiteWebSocketFeed.latestData.get(ce.token);
            KiteWebSocketFeed.KiteData peData = KiteWebSocketFeed.latestData.get(pe.token);
            if (ceData == null || peData == null) continue;

            finalTokens.add(ce.token);
            finalTokens.add(pe.token);

            DynamicYieldRecord rec = new DynamicYieldRecord();
            rec.instrument = stock;
            rec.spotPrice = spotPrices.get(stock); // Fallback to DB if live is missing
            if (KiteWebSocketFeed.latestData.containsKey(underlyingTokens.get(stock))) {
                double liveSpot = KiteWebSocketFeed.latestData.get(underlyingTokens.get(stock)).ltp;
                if(liveSpot > 0) rec.spotPrice = liveSpot;
            }
            rec.expiry = ce.expiry;
            
            rec.ceToken = ce.token;
            rec.ceStrike = ce.strike;
            rec.ceLtp = ceData.ltp;
            rec.ceMargin = getSingleMargin(ce, ceData.ltp);
            if (rec.ceMargin > 0) rec.ceYield = ((rec.ceLtp * ce.lotSize) / rec.ceMargin) * 100.0;
            
            rec.peToken = pe.token;
            rec.peStrike = pe.strike;
            rec.peLtp = peData.ltp;
            rec.peMargin = getSingleMargin(pe, peData.ltp);
            if (rec.peMargin > 0) rec.peYield = ((rec.peLtp * pe.lotSize) / rec.peMargin) * 100.0;
            
            rec.combinedMargin = getBasketMargin(pe, ce, peData.ltp, ceData.ltp);
            double combinedPremiumValue = (rec.peLtp + rec.ceLtp) * pe.lotSize;
            if (rec.combinedMargin > 0) rec.combinedYield = (combinedPremiumValue / rec.combinedMargin) * 100.0;
            
            newRecords.add(rec);
        }

        // Update the global list atomically
        latestDynamicYields = newRecords;

        // Unsubscribe from rejected candidates
        System.out.println("[DynamicYieldEngine] Unsubscribing from " + (tokensToSub.size() - finalTokens.size()) + " rejected targets to save bandwidth.");
        KiteWebSocketFeed.subscribeBulk(new ArrayList<>(finalTokens));
        
        db.conn.close();
        System.out.println("[DynamicYieldEngine] Cycle Complete. Generated " + newRecords.size() + " highly dynamic targets.");
    }


    private static List<OptionContract> getCandidateOptions(Connection conn, String symbol, String type, double minStrike, double maxStrike) {
        List<OptionContract> list = new ArrayList<>();
        String sql = "SELECT INSTRUMENT_TOKEN, TRADINGSYMBOL, STRIKE, LOT_SIZE, TO_CHAR(EXPIRY, 'DD-Mon-YYYY') as EXP_STR, EXCHANGE " +
                     "FROM TBL_ML_KITE_INSTRUMENTS " +
                     "WHERE NAME = ? AND INSTRUMENT_TYPE = ? AND STRIKE BETWEEN ? AND ? " +
                     "AND EXPIRY >= TRUNC(SYSDATE) " +
                     "ORDER BY EXPIRY ASC, STRIKE ASC";
        try (PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, symbol);
            stmt.setString(2, type);
            stmt.setDouble(3, minStrike);
            stmt.setDouble(4, maxStrike);
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    OptionContract oc = new OptionContract();
                    oc.symbol = symbol;
                    oc.token = rs.getInt("INSTRUMENT_TOKEN");
                    oc.tradingsymbol = rs.getString("TRADINGSYMBOL");
                    oc.strike = rs.getDouble("STRIKE");
                    oc.lotSize = rs.getInt("LOT_SIZE");
                    oc.expiry = rs.getString("EXP_STR");
                    oc.type = type;
                    oc.exchange = rs.getString("EXCHANGE");
                    list.add(oc);
                }
            }
        } catch (Exception e) { e.printStackTrace(); }
        return list;
    }

    private static double getSingleMargin(OptionContract opt, double price) {
        if (singleMarginCache.containsKey(opt.token)) {
            return singleMarginCache.get(opt.token);
        }
        try {
            String url = "https://kite-beta.zerodha.com/oms/margins/basket?consider_positions=true&mode=compact";
            JSONArray payloadArray = new JSONArray();
            JSONObject order = new JSONObject();
            order.put("exchange", opt.exchange);
            order.put("tradingsymbol", opt.tradingsymbol);
            order.put("transaction_type", "SELL");
            order.put("variety", "regular");
            order.put("product", "NRML");
            order.put("order_type", price > 0 ? "LIMIT" : "MARKET");
            order.put("quantity", opt.lotSize);
            order.put("price", price);
            order.put("trigger_price", 0);
            payloadArray.put(order);

            org.jsoup.Connection.Response response = Jsoup.connect(url)
                .header("accept", "application/json, text/plain, */*")
                .header("authorization", AUTH_TOKEN)
                .header("x-kite-app-uuid", APP_UUID)
                .ignoreContentType(true)
                .method(org.jsoup.Connection.Method.POST)
                .requestBody(payloadArray.toString())
                .execute();

            JSONObject json = new JSONObject(response.body());
            if (json.has("data") && json.getJSONObject("data").has("initial")) {
                double margin = json.getJSONObject("data").getJSONObject("initial").getDouble("total");
                singleMarginCache.put(opt.token, margin);
                return margin;
            }
        } catch (Exception e) { System.err.println("Margin fetch failed: " + e.getMessage()); }
        return 0.0;
    }

    private static double getBasketMargin(OptionContract pe, OptionContract ce, double pePrice, double cePrice) {
        String cacheKey = pe.token + "_" + ce.token;
        if (combinedMarginCache.containsKey(cacheKey)) {
            return combinedMarginCache.get(cacheKey);
        }
        try {
            String url = "https://kite-beta.zerodha.com/oms/margins/basket?consider_positions=true&mode=compact";
            JSONArray payloadArray = new JSONArray();
            
            JSONObject peOrder = new JSONObject();
            peOrder.put("exchange", pe.exchange);
            peOrder.put("tradingsymbol", pe.tradingsymbol);
            peOrder.put("transaction_type", "SELL");
            peOrder.put("variety", "regular");
            peOrder.put("product", "NRML");
            peOrder.put("order_type", pePrice > 0 ? "LIMIT" : "MARKET");
            peOrder.put("quantity", pe.lotSize);
            peOrder.put("price", pePrice);
            peOrder.put("trigger_price", 0);
            payloadArray.put(peOrder);

            JSONObject ceOrder = new JSONObject();
            ceOrder.put("exchange", ce.exchange);
            ceOrder.put("tradingsymbol", ce.tradingsymbol);
            ceOrder.put("transaction_type", "SELL");
            ceOrder.put("variety", "regular");
            ceOrder.put("product", "NRML");
            ceOrder.put("order_type", cePrice > 0 ? "LIMIT" : "MARKET");
            ceOrder.put("quantity", ce.lotSize);
            ceOrder.put("price", cePrice);
            ceOrder.put("trigger_price", 0);
            payloadArray.put(ceOrder);

            org.jsoup.Connection.Response response = Jsoup.connect(url)
                .header("accept", "application/json, text/plain, */*")
                .header("authorization", AUTH_TOKEN)
                .header("x-kite-app-uuid", APP_UUID)
                .ignoreContentType(true)
                .method(org.jsoup.Connection.Method.POST)
                .requestBody(payloadArray.toString())
                .execute();

            JSONObject json = new JSONObject(response.body());
            if (json.has("data") && json.getJSONObject("data").has("initial")) {
                double margin = json.getJSONObject("data").getJSONObject("initial").getDouble("total");
                combinedMarginCache.put(cacheKey, margin);
                return margin;
            }
        } catch (Exception e) { System.err.println("Basket margin fetch failed: " + e.getMessage()); }
        return 0.0;
    }

    public static class OptionContract {
        public String symbol;
        public int token;
        public String tradingsymbol;
        public double strike;
        public int lotSize;
        public String expiry;
        public String type;
        public String exchange;
    }
}
