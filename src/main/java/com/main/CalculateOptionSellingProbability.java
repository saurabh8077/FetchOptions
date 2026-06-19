package com.main;



import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.text.DecimalFormat;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Scanner;

import org.json.JSONArray;
import org.json.JSONObject;
import org.jsoup.Connection;
import org.jsoup.Jsoup;

public class CalculateOptionSellingProbability {

    public static DBOracle db = new DBOracle();
   
    // Copy token from FetchHistoricalFridays latest state
    private static final String AUTH_TOKEN = "enctoken R9lL9zrzoE0yOfRowX7Vuc5mjnmUVde2xBJG+LjBEtExIM2MOifq/JhOHCGMuOFbwki0auiJU2bqnstFV3bePZTdn1t1/Ht7TvxE/fvRtmPd7fsdCqQRHw==";
    private static final String APP_UUID   = "21da7cf8-1a69-485e-8130-07345d4e7fbb";
    private static final String USER_ID    = "TV3747";
    private static final String KITE_VER   = "3.0.0";
    private static final String USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36";

    public static void main(String[] args) {
        Scanner sc = new Scanner(System.in);
        System.out.println("====== OPTION SELLING BATCH YIELD CALCULATOR ======");
        System.out.print("Enter comma-separated Instruments, type ALL, or exactly REFRESH to rigorously re-test target pairs: ");
        String baseNameInput = sc.nextLine().trim().toUpperCase();
       
        if (baseNameInput.isEmpty()) return;

        try {
            if (db.conn == null || db.conn.isClosed()) db = new DBOracle();
           
            List<String> targetInstruments = new ArrayList<>();
           
            if (baseNameInput.equals("ALL")) {
                System.out.println("Fetching all distinct F&O instruments... this may inherently take extremely huge durations!");
                String sql = "SELECT DISTINCT NAME FROM TBL_ML_KITE_INSTRUMENTS WHERE STRIKE > 0 and name not in (select distinct INSTRUMENT_NAME from TBL_ML_OPTION_STRANGLE_YIELD where date_run>sysdate-1/3)";
                try (PreparedStatement stmt = db.conn.prepareStatement(sql);
                     ResultSet rs = stmt.executeQuery()) {
                    while (rs.next()) {
                        String name = rs.getString(1);
                        if(name != null && !name.trim().isEmpty()) {
                            targetInstruments.add(name.trim());
                        }
                    }
                }
            } else if (baseNameInput.equals("REFRESH")) {
                System.out.println("Executing targeted Top-Yield refresh pipeline structurally...");
                // Fetch perfectly bounded targets natively mapping constraints!
                String refreshSql = "SELECT DISTINCT INSTRUMENT_NAME FROM TBL_ML_OPTION_STRANGLE_YIELD " +
                                    "WHERE PE_SAFETY_PROB > 99 AND CE_SAFETY_PROB > 99 " +
                                    "AND YIELD_PCT > 1 AND (EXPIRY_DATE - TRUNC(SYSDATE)) < 15";
                try (PreparedStatement stmt = db.conn.prepareStatement(refreshSql);
                     ResultSet rs = stmt.executeQuery()) {
                    while (rs.next()) {
                        String name = rs.getString(1);
                        if(name != null && !name.trim().isEmpty()) {
                            targetInstruments.add(name.trim());
                        }
                    }
                }
                // Purge specific targeted assets completely executing strict wipe before looping
                if (!targetInstruments.isEmpty()) {
                    String deleteSql = "DELETE FROM TBL_ML_OPTION_STRANGLE_YIELD WHERE INSTRUMENT_NAME = ?";
                    try (PreparedStatement delStmt = db.conn.prepareStatement(deleteSql)) {
                        db.conn.setAutoCommit(false);
                        for (String instName : targetInstruments) {
                            delStmt.setString(1, instName);
                            delStmt.addBatch();
                        }
                        delStmt.executeBatch();
                        db.conn.commit();
                    } catch(Exception e) { db.conn.rollback(); }
                    db.conn.setAutoCommit(true);
                    System.out.println("Successfully flushed " + targetInstruments.size() + " active assets... Generating fresh probabilities strictly.");
                } else {
                    System.out.println("No highly active candidate targets exactly intercepted.");
                }
            } else {
                for (String p : baseNameInput.split(",")) {
                    if (!p.trim().isEmpty()) {
                        targetInstruments.add(p.trim());
                    }
                }
            }

            int[] slabs = {0 , 5, 10, 15, 20};
            DecimalFormat df = new DecimalFormat("#.##");

            for (String currentInst : targetInstruments) {
                System.out.println("\n==========================================================================================");
                System.out.println("Processing: " + currentInst);
               
                String underlyingSymbol = getUnderlyingTradingSymbol(currentInst);
                long uToken = getInstrumentToken(underlyingSymbol);
                if (uToken == 0) {
                    System.out.println(" [!] Underlying Token not found for " + underlyingSymbol + " - Skipped.");
                    continue;
                }
               
                System.out.println("  > Dropping legacy entries & refreshing exact 5-Year Historical Math Boundaries...");
                refreshHistoricalData(underlyingSymbol, uToken);
               
                System.out.print("  > Spot Price for " + underlyingSymbol + " ... ");
                double spotLTP = fetchLTP(uToken, false);
                System.out.println(spotLTP);
                if (spotLTP <= 0) {
                    System.out.println(" [!] Spot price is invalid. Skipped.");
                    continue;
                }

                List<Date> expiries = getNextExpiries(currentInst);
                if (expiries.isEmpty()) {
                    System.out.println(" [!] No valid options expiries found in DB for " + currentInst);
                    continue;
                }

                int maxExp = Math.min(4, expiries.size());
                for (int i = 0; i < maxExp; i++) {
                    Date targetExpiry = expiries.get(i);
                    long dte = java.time.temporal.ChronoUnit.DAYS.between(LocalDate.now(), targetExpiry.toLocalDate());
                    int tradingDays = Math.max(1, (int) Math.round(dte * (250.0 / 365.0)));
                    String tName = dte + " Days";
                   
                    System.out.println("  -- Timeline: " + tName + " (" + targetExpiry + ") [Trailing Base: " + tradingDays + " Trade Days]");

                    for (int slab : slabs) {
                        double targetLowerStrikeFloor = spotLTP * (1 - (slab / 100.0));
                        double targetUpperStrikeCeil  = spotLTP * (1 + (slab / 100.0));

                        List<OptionContract> peCandidates = getClosestOptionContracts(currentInst, "PE", targetLowerStrikeFloor, targetExpiry, 15);
                        List<OptionContract> ceCandidates = getClosestOptionContracts(currentInst, "CE", targetUpperStrikeCeil, targetExpiry, 15);

                        OptionContract peContract = null;
                        double peLTP = 0;
                        for (OptionContract oc : peCandidates) {
                            peLTP = fetchLTP(oc.token, true);
                            if (peLTP > 0) { peContract = oc; break; }
                        }
                        if (peContract == null && !peCandidates.isEmpty()) {
                            peContract = peCandidates.get(0); peLTP = 0.0;
                        }

                        OptionContract ceContract = null;
                        double ceLTP = 0;
                        for (OptionContract oc : ceCandidates) {
                            ceLTP = fetchLTP(oc.token, true);
                            if (ceLTP > 0) { ceContract = oc; break; }
                        }
                        if (ceContract == null && !ceCandidates.isEmpty()) {
                            ceContract = ceCandidates.get(0); ceLTP = 0.0;
                        }

                        if (peContract == null || ceContract == null) {
                            System.out.println(String.format("    -> [%d%%] Failed: Not enough OTM strikes.", slab));
                            continue;
                        }

                        // Mathematically extract the true percentage difference the Strike holds over the Spot price.
                        double peActualDiff = ((spotLTP - peContract.strike) / spotLTP) * 100.0;
                        double ceActualDiff = ((ceContract.strike - spotLTP) / spotLTP) * 100.0;
                       
                        // Map explicitly isolated values dynamically!
                        SafetyMetrics safety = getStatisticalSafety(underlyingSymbol, tradingDays, Math.abs(peActualDiff), Math.abs(ceActualDiff));

                        double basketMargin = getBasketMargin(peContract, ceContract, peLTP, ceLTP);
                       
                        double combinedPremiumValue = (peLTP + ceLTP) * peContract.lotSize;
                        double yieldPct = 0.0;
                        if (basketMargin > 0) {
                            yieldPct = (combinedPremiumValue / basketMargin) * 100.0;
                        }
                       
                        // Output minimal processing status
                        System.out.println(String.format("    -> [%d%% Slab] PE Prob: %s%% | CE Prob: %s%% | Yield: %s%%",
                            slab, df.format(safety.peProbability), df.format(safety.ceProbability), df.format(yieldPct)));

                        // Save row to DB
                        saveYieldToDb(currentInst, tName, targetExpiry, slab, safety.peProbability, safety.ceProbability, peActualDiff, ceActualDiff,
                            peContract.tradingsymbol, ceContract.tradingsymbol, peLTP, ceLTP, basketMargin, yieldPct,
                            spotLTP, safety.totalPeriods, safety.safePeriodsPE, combinedPremiumValue, peContract.lotSize);
                    }
                }
               
                // Keep some padding between heavy calculations to respect rate limits between instruments
                Thread.sleep(1000);
            }
           
            System.out.println("Batch Processing Completed!");

        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private static void saveYieldToDb(String instrumentName, String timeframe, Date expiry, int slab,
                                      double peProb, double ceProb, double peActualPct, double ceActualPct,
                                      String peSymbol, String ceSymbol, double peLtp, double ceLtp, double margin, double yield,
                                      double spotLtp, long totalPeriods, long safePeriods, double combinedPremiumAmt, int lotSize) {
        String sql = "INSERT INTO TBL_ML_OPTION_STRANGLE_YIELD " +
                     "(INSTRUMENT_NAME, TIMEFRAME, EXPIRY_DATE, SLAB_PCT, PE_ACTUAL_PCT, CE_ACTUAL_PCT, PE_SAFETY_PROB, CE_SAFETY_PROB, " +
                     "PE_STRIKE_SYMBOL, CE_STRIKE_SYMBOL, PE_LTP, CE_LTP, COMBINED_MARGIN, YIELD_PCT, SPOT_PRICE, TOTAL_PERIODS, SAFE_PERIODS, COMBINED_PREMIUM_AMOUNT, LOT_SIZE, DATE_RUN) " +
                     "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, SYSDATE)";
        try (PreparedStatement stmt = db.conn.prepareStatement(sql)) {
            stmt.setString(1, instrumentName);
            stmt.setString(2, timeframe);
            stmt.setDate(3, expiry);
            stmt.setDouble(4, slab);
            stmt.setDouble(5, peActualPct);
            stmt.setDouble(6, ceActualPct);
            stmt.setDouble(7, peProb);
            stmt.setDouble(8, ceProb);
            stmt.setString(9, peSymbol);
            stmt.setString(10, ceSymbol);
            stmt.setDouble(11, peLtp);
            stmt.setDouble(12, ceLtp);
            stmt.setDouble(13, margin);
            stmt.setDouble(14, yield);
            stmt.setDouble(15, spotLtp);
            stmt.setLong(16, totalPeriods);
            stmt.setLong(17, safePeriods);
            stmt.setDouble(18, combinedPremiumAmt);
            stmt.setInt(19, lotSize);
            stmt.executeUpdate();
        } catch (SQLException e) {
            System.err.println("Database insert error: " + e.getMessage());
        }
    }

    private static void refreshHistoricalData(String ts, long token) {
        try {
            // 1. Force flush any old historical memory instances for stringently this exact framework asset.
            try (PreparedStatement stmt = db.conn.prepareStatement("DELETE FROM TBL_ML_KITE_HIST_FRIDAYS WHERE TRADINGSYMBOL = ?")) {
                stmt.setString(1, ts);
                stmt.executeUpdate();
            }
           
            // 2. Safely call structural 5-Year timeline.
            LocalDate endDate = LocalDate.now();
            LocalDate startDate = endDate.minusYears(5);
            String from = startDate.format(DateTimeFormatter.ofPattern("yyyy-MM-dd"));
            String to = endDate.format(DateTimeFormatter.ofPattern("yyyy-MM-dd"));
           
            String url = "https://kite-beta.zerodha.com/oms/instruments/historical/" + token + "/day?from=" + from + "&to=" + to;
           
            Connection.Response response = Jsoup.connect(url)
                .header("accept", "application/json")
                .header("authorization", AUTH_TOKEN)
                .header("x-kite-app-uuid", APP_UUID)
                .header("x-kite-userid", USER_ID)
                .header("x-kite-version", KITE_VER)
                .header("User-Agent", USER_AGENT)
                .ignoreHttpErrors(true).ignoreContentType(true)
                .method(Connection.Method.GET)
                .execute();

            Thread.sleep(350);
           
            JSONObject root = new JSONObject(response.body());
            if ("success".equals(root.optString("status"))) {
                JSONObject data = root.optJSONObject("data");
                if (data != null && data.has("candles")) {
                    JSONArray candles = data.getJSONArray("candles");
                   
                    String insertSql = "INSERT INTO TBL_ML_KITE_HIST_FRIDAYS "
                                     + "(TRADINGSYMBOL, INSTRUMENT_TOKEN, TRADE_DATE, OPEN_PRICE, HIGH_PRICE, LOW_PRICE, CLOSE_PRICE, VOLUME) "
                                     + "VALUES (?, ?, ?, ?, ?, ?, ?, ?)";
                    db.conn.setAutoCommit(false);
                    try (PreparedStatement stmt = db.conn.prepareStatement(insertSql)) {
                        for (int i = 0; i < candles.length(); i++) {
                            JSONArray c = candles.getJSONArray(i);
                            String timeString = c.getString(0);
                            LocalDate cDate = LocalDate.parse(timeString.substring(0, 10));
                           
                            stmt.setString(1, ts);
                            stmt.setLong(2, token);
                            stmt.setDate(3, Date.valueOf(cDate));
                            stmt.setDouble(4, c.getDouble(1));
                            stmt.setDouble(5, c.getDouble(2));
                            stmt.setDouble(6, c.getDouble(3));
                            stmt.setDouble(7, c.getDouble(4));
                            stmt.setLong(8, c.getLong(5));
                            stmt.addBatch();
                        }
                        stmt.executeBatch();
                        db.conn.commit();
                    } catch (Exception ex) { db.conn.rollback(); }
                    db.conn.setAutoCommit(true);
                }
            }
            // We have completely bypassed static variance calculation mappings here.
        } catch (Exception e) { System.err.println("  [!] Failed Historical Execution Block: " + e.getMessage()); }
    }
    static class SafetyMetrics {
        double peProbability = 0.0;
        double ceProbability = 0.0;
        long totalPeriods = 0;
        long safePeriodsPE = 0;
        long safePeriodsCE = 0;
    }

    private static SafetyMetrics getStatisticalSafety(String symbol, int tradingDays, double peActualDiff, double ceActualDiff) {
        SafetyMetrics sm = new SafetyMetrics();
        // Native exact-DTE dynamic probabilistic engine matching isolated PE/CE limits.
        String sql = "SELECT COUNT(*) as T_COUNT, " +
                     "SUM(CASE WHEN PCT_DIFF >= ? THEN 1 ELSE 0 END) as SAFE_PE, " +
                     "SUM(CASE WHEN PCT_DIFF <= ? THEN 1 ELSE 0 END) as SAFE_CE " +
                     "FROM ( " +
                     "  SELECT ((CLOSE_PRICE - LAG(CLOSE_PRICE, ?) OVER(ORDER BY TRADE_DATE ASC)) " +
                     "         / NULLIF(LAG(CLOSE_PRICE, ?) OVER(ORDER BY TRADE_DATE ASC), 0)) * 100 AS PCT_DIFF " +
                     "  FROM TBL_ML_KITE_HIST_FRIDAYS WHERE TRADINGSYMBOL = ? " +
                     ") WHERE PCT_DIFF IS NOT NULL";
       
        try (PreparedStatement stmt = db.conn.prepareStatement(sql)) {
            stmt.setDouble(1, -Math.abs(peActualDiff)); // Downside bounds stringency
            stmt.setDouble(2, Math.abs(ceActualDiff));  // Upside bounds stringency
            stmt.setInt(3, tradingDays);
            stmt.setInt(4, tradingDays);
            stmt.setString(5, symbol);

            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    sm.totalPeriods = rs.getLong("T_COUNT");
                    sm.safePeriodsPE = rs.getLong("SAFE_PE");
                    sm.safePeriodsCE = rs.getLong("SAFE_CE");
                    if (sm.totalPeriods > 0) {
                        sm.peProbability = ((double) sm.safePeriodsPE / sm.totalPeriods) * 100.0;
                        sm.ceProbability = ((double) sm.safePeriodsCE / sm.totalPeriods) * 100.0;
                    }
                }
            }
        } catch (SQLException e) { }
        return sm;
    }

    private static List<OptionContract> getClosestOptionContracts(String nameBase, String type, double targetStrike, Date expiry, int limit) {
        List<OptionContract> list = new ArrayList<>();
        // Enforce strict boundary: PE only searches Further Downside, CE only searches Further Upside
        String filter = type.equals("PE") ? "AND STRIKE <= ? ORDER BY STRIKE DESC " : "AND STRIKE >= ? ORDER BY STRIKE ASC ";

        String sql = "SELECT INSTRUMENT_TOKEN, TRADINGSYMBOL, EXCHANGE, LOT_SIZE, STRIKE " +
                     "FROM TBL_ML_KITE_INSTRUMENTS " +
                     "WHERE UPPER(NAME) = ? AND INSTRUMENT_TYPE = ? AND EXPIRY = ? " +
                     filter + "FETCH FIRST " + limit + " ROWS ONLY";
        try (PreparedStatement stmt = db.conn.prepareStatement(sql)) {
            stmt.setString(1, nameBase.toUpperCase());
            stmt.setString(2, type);
            stmt.setDate(3, expiry);
            stmt.setDouble(4, targetStrike);
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    OptionContract oc = new OptionContract();
                    oc.token = rs.getLong("INSTRUMENT_TOKEN");
                    oc.tradingsymbol = rs.getString("TRADINGSYMBOL");
                    oc.exchange = rs.getString("EXCHANGE");
                    oc.lotSize = rs.getInt("LOT_SIZE");
                    oc.strike = rs.getDouble("STRIKE");
                    list.add(oc);
                }
            }
        } catch (SQLException e) { }
       
        // If the pure mathematical boundary is completely OUTSIDE the available Option Chain issued by the NSE for this month:
        if (list.isEmpty()) {
            // Snap to the absolute furthest edge of the option chain instead!
            String fallbackFilter = type.equals("PE") ? "ORDER BY STRIKE ASC " : "ORDER BY STRIKE DESC ";
            String fallbackSql = "SELECT INSTRUMENT_TOKEN, TRADINGSYMBOL, EXCHANGE, LOT_SIZE, STRIKE " +
                                 "FROM TBL_ML_KITE_INSTRUMENTS " +
                                 "WHERE UPPER(NAME) = ? AND INSTRUMENT_TYPE = ? AND EXPIRY = ? " +
                                 fallbackFilter + "FETCH FIRST " + limit + " ROWS ONLY";
            try (PreparedStatement stmt2 = db.conn.prepareStatement(fallbackSql)) {
                stmt2.setString(1, nameBase.toUpperCase());
                stmt2.setString(2, type);
                stmt2.setDate(3, expiry);
                try (ResultSet rs2 = stmt2.executeQuery()) {
                    while (rs2.next()) {
                        OptionContract oc = new OptionContract();
                        oc.token = rs2.getLong("INSTRUMENT_TOKEN");
                        oc.tradingsymbol = rs2.getString("TRADINGSYMBOL");
                        oc.exchange = rs2.getString("EXCHANGE");
                        oc.lotSize = rs2.getInt("LOT_SIZE");
                        oc.strike = rs2.getDouble("STRIKE");
                        list.add(oc);
                    }
                }
            } catch (SQLException e) { }
        }
        return list;
    }

    private static List<Date> getNextExpiries(String baseName) {
        List<Date> list = new ArrayList<>();
        String sql = "SELECT DISTINCT EXPIRY FROM TBL_ML_KITE_INSTRUMENTS " +
                     "WHERE UPPER(NAME) = ? AND INSTRUMENT_TYPE IN ('CE','PE') " +
                     "AND EXPIRY >= TRUNC(SYSDATE) " +
                     "ORDER BY EXPIRY ASC";
        try (PreparedStatement stmt = db.conn.prepareStatement(sql)) {
            stmt.setString(1, baseName.toUpperCase());
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    list.add(rs.getDate(1));
                }
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
        return list;
    }

    private static double fetchLTP(long instrumentToken, boolean requireLiquidity) {
        try {
            String todayStr = LocalDate.now().minusDays(2).toString();
            String past = LocalDate.now().minusDays(5).toString();
            String url = "https://kite-beta.zerodha.com/oms/instruments/historical/" + instrumentToken + "/day?from=" + past + "&to=" + todayStr;
           
            Connection.Response response = Jsoup.connect(url)
                .header("accept", "application/json")
                .header("authorization", AUTH_TOKEN)
                .header("x-kite-app-uuid", APP_UUID)
                .header("x-kite-userid", USER_ID)
                .header("x-kite-version", KITE_VER)
                .ignoreHttpErrors(true)
                .ignoreContentType(true)
                .method(Connection.Method.GET)
                .execute();

            Thread.sleep(350);

            JSONObject root = new JSONObject(response.body());
            if ("success".equals(root.optString("status"))) {
                JSONObject data = root.optJSONObject("data");
                if (data != null) {
                    JSONArray candles = data.optJSONArray("candles");
                    if (candles != null && candles.length() > 0) {
                        JSONArray lastCandle = candles.getJSONArray(candles.length() - 1);
                        String candleDate = lastCandle.getString(0).substring(0, 10);
                        double closePrice = lastCandle.getDouble(4);
                       
                        if (requireLiquidity) {
                        	// Enforce that the option contract must have been traded today
                            if (!candleDate.equals(todayStr)) {
                                return 0.0;
                            }

                            long volume = lastCandle.optLong(5, 0);
                            long oi = lastCandle.length() > 6 ? lastCandle.optLong(6, 0) : 0;
                            if (volume <= 0 && oi <= 0) {
                                return 0.0;
                            }
                        }
                        return closePrice;
                    }
                }
            }
        } catch (Exception e) { }
       
        // --- FALLBACK TO LOCAL DATABASE CACHE ---
        // For options (requireLiquidity = true), we bypass database fallback to enforce "traded today only"
        if (requireLiquidity) {
            return 0.0;
        }
       
        try {
            // 1. Check Primary Historical table (For Spot Prices natively cached by refresh engine)
            String sql1 = "SELECT CLOSE_PRICE FROM TBL_ML_KITE_HIST_FRIDAYS WHERE INSTRUMENT_TOKEN = ? ORDER BY TRADE_DATE DESC FETCH FIRST 1 ROWS ONLY";
            try (PreparedStatement stmt = db.conn.prepareStatement(sql1)) {
                stmt.setLong(1, instrumentToken);
                try (ResultSet rs = stmt.executeQuery()) {
                    if (rs.next()) return rs.getDouble(1);
                }
            }
        } catch (Exception e) { }
       
        return 0.0;
    }

    private static double getBasketMargin(OptionContract pe, OptionContract ce, double pePrice, double cePrice) {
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

            Connection.Response response = Jsoup.connect(url)
                .header("accept", "application/json, text/plain, */*")
                .header("authorization", AUTH_TOKEN)
                .header("x-kite-app-uuid", APP_UUID)
                .header("x-kite-userid", USER_ID)
                .header("x-kite-version", KITE_VER)
                .header("Content-Type", "application/json")
                .requestBody(payloadArray.toString())
                .ignoreHttpErrors(true)
                .ignoreContentType(true)
                .method(Connection.Method.POST)
                .execute();

            Thread.sleep(500);

            JSONObject root = new JSONObject(response.body());
            if ("success".equals(root.optString("status"))) {
                JSONObject data = root.optJSONObject("data");
                if (data != null && data.has("final")) {
                    return data.getJSONObject("final").optDouble("total", 0.0);
                }
            }
        } catch (Exception e) { }
        return 0.0;
    }

    private static String getUnderlyingTradingSymbol(String optName) {
        String name = optName.toUpperCase().trim();
        if (name.equals("NIFTY")) return "NIFTY 50";
        if (name.equals("BANKNIFTY")) return "NIFTY BANK";
        if (name.equals("FINNIFTY")) return "NIFTY FIN SERVICE";
        if (name.equals("MIDCPNIFTY")) return "NIFTY MID SELECT";
        return name;
    }

    private static long getInstrumentToken(String symbol) throws SQLException {
        long token = 0;
        String sql = "SELECT INSTRUMENT_TOKEN FROM TBL_ML_KITE_INSTRUMENTS " +
                     "WHERE UPPER(TRADINGSYMBOL) = ? AND SEGMENT IN ('INDICES', 'NSE', 'BSE') " +
                     "ORDER BY CASE WHEN SEGMENT='INDICES' THEN 1 ELSE 2 END ASC FETCH FIRST 1 ROWS ONLY";
        try (PreparedStatement stmt = db.conn.prepareStatement(sql)) {
            stmt.setString(1, symbol);
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) token = rs.getLong(1);
            }
        }
        return token;
    }

    static class OptionContract {
        long token;       String tradingsymbol;
        String exchange;  int lotSize;
        double strike;
    }
}