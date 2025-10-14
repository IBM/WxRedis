package WxRedis.services;

// -----( IS Java Code Template v1.2

import com.wm.data.*;
import com.wm.util.Values;
import com.wm.app.b2b.server.Service;
import com.wm.app.b2b.server.ServiceException;
// --- <<IS-START-IMPORTS>> ---
import com.wm.util.coder.IDataJSONCoder;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import com.wm.passman.PasswordManagerException;
import com.wm.app.b2b.server.globalvariables.GlobalVariablesException;
import com.wm.app.b2b.server.globalvariables.GlobalVariablesManager;
import com.wm.app.b2b.server.globalvariables.PackageVariablesManager;
import redistools.Redis;
import redis.clients.jedis.Connection;
import redis.clients.jedis.ConnectionPool;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.params.ScanParams;
import redis.clients.jedis.resps.ScanResult;
import redis.clients.jedis.JedisCluster;
// --- <<IS-END-IMPORTS>> ---

public final class cache

{
	// ---( internal utility methods )---

	final static cache _instance = new cache();

	static cache _newInstance() { return new cache(); }

	static cache _cast(Object o) { return (cache)o; }

	// ---( server methods )---




	public static final void deleteAllCacheEntities (IData pipeline)
        throws ServiceException
	{
		// --- <<IS-START(deleteAllCacheEntities)>> ---
		// @sigtype java 3.5
		// [i] field:0:optional isClustered
		// [i] field:0:required pattern
		// [o] field:0:optional error
		// [o] field:0:optional status
		// [o] field:0:optional deletedCount
		final int SCAN_COUNT = 100;
		JedisCluster jc = null;
		String error = null;
		String status = "failed";
		long deletedCount = 0;
		
		// --- Pipeline input ---
		IDataCursor pipelineCursor = pipeline.getCursor();
		String isClustered = IDataUtil.getString(pipelineCursor, "isClustered");
		String pattern = IDataUtil.getString(pipelineCursor, "pattern");
		pipelineCursor.destroy();
		
		// --- Resolve from GlobalVariables if not provided ---
		if (isClustered == null) {
		    try {
		        String gv = GlobalVariablesManager.getInstance()
		            .getGlobalVariableValue("WxRedis", "redisIsClustered").getValue();
		        isClustered = (gv == null ? "false" : gv);
		    } catch (GlobalVariablesException | PasswordManagerException e) {
		        isClustered = "false";
		        error = "Error fetching global variable: " + e.getMessage();
		    }
		}
		
		try {
		    // ---- Only proceed if pattern is not null ----
		    if (pattern != null && !pattern.isEmpty()&& !"*".equals(pattern)) {
		        if ("true".equalsIgnoreCase(isClustered)) {
		            // --- Clustered Redis ---
		            jc = Redis.getRedisClusterInstance();
		
		            for (Map.Entry<String, ConnectionPool> entry : jc.getClusterNodes().entrySet()) {
		                try (Connection connection = entry.getValue().getResource();
		                     Jedis jedisNode = new Jedis(connection)) {
		
		                    // skip replicas
		                    String roleInfo = jedisNode.info("replication");
		                    if (!roleInfo.contains("role:master")) continue;
		
		                    String cursor = ScanParams.SCAN_POINTER_START;
		                    ScanParams scanParams = new ScanParams().count(SCAN_COUNT).match(pattern);
		
		                    do {
		                        ScanResult<String> scanResult = jedisNode.scan(cursor, scanParams);
		                        List<String> keys = scanResult.getResult();
		                        if (!keys.isEmpty()) {
		                            deletedCount += jedisNode.del(keys.toArray(new String[0]));
		                        }
		                        cursor = scanResult.getCursor();
		                    } while (!cursor.equals(ScanParams.SCAN_POINTER_START));
		                }
		            }
		        } else {
		            // --- Standalone Redis ---
		            JedisPool jedisPool = Redis.getRedisPool();
		            try (Jedis jedisStandalone = jedisPool.getResource()) {
		                String cursor = ScanParams.SCAN_POINTER_START;
		                ScanParams scanParams = new ScanParams().count(SCAN_COUNT).match(pattern);
		
		                do {
		                    ScanResult<String> scanResult = jedisStandalone.scan(cursor, scanParams);
		                    List<String> keys = scanResult.getResult();
		                    if (!keys.isEmpty()) {
		                        deletedCount += jedisStandalone.del(keys.toArray(new String[0]));
		                    }
		                    cursor = scanResult.getCursor();
		                } while (!cursor.equals(ScanParams.SCAN_POINTER_START));
		            }
		        }
		    } else {
		        error = "Pattern is null, empty or '*'. No deletion performed.";
		    }
		
		    if (deletedCount > 0) {
		        status = "success";
		    } else if (error == null) {
		        error = "No keys found for deletion.";
		    }
		} catch (Exception e) {
		    error = e.toString();
		}
		
		// --- Pipeline output ---
		IDataCursor pipelineCursor_1 = pipeline.getCursor();
		IDataUtil.put(pipelineCursor_1, "status", status);
		IDataUtil.put(pipelineCursor_1, "deletedCount", String.valueOf(deletedCount));
		if (error != null) {
		    IDataUtil.put(pipelineCursor_1, "error", error);
		}
		pipelineCursor_1.destroy();
		// --- <<IS-END>> ---

                
	}



	public static final void deleteCacheEntity (IData pipeline)
        throws ServiceException
	{
		// --- <<IS-START(deleteCacheEntity)>> ---
		// @sigtype java 3.5
		// [i] field:0:required key
		// [i] field:0:optional isClustered
		// [o] field:0:required status
		// [o] field:0:required error
		Jedis jedis = null;
		String error = null;
		String status = "failed";
		Long result =null;
		JedisCluster jc= null;
		// pipeline
		IDataCursor pipelineCursor = pipeline.getCursor();
			String	key = IDataUtil.getString( pipelineCursor, "key" );
			String	isClustered = IDataUtil.getString( pipelineCursor, "isClustered" );
			
		
		pipelineCursor.destroy();
		if(isClustered == null){
			//test
			String gv = null;
			try {
				 gv = GlobalVariablesManager.getInstance().getGlobalVariableValue("WxRedis","redisIsClustered").getValue();
				 if (gv == null){ isClustered = "false";}else {isClustered = gv;}
			} catch (GlobalVariablesException | PasswordManagerException e) {
				// TODO Auto-generated catch block
				e.printStackTrace();
				isClustered = "false";
			} 
		}
		try{
			if(isClustered.equalsIgnoreCase("true")){
				jc=	Redis.getRedisClusterInstance();
				result=jc.del(key);
				if (result==0){
					error="No key avalilable for delete";
				}else status="success";
			}else{
			JedisPool jedisPool=Redis.getRedisPool();
			jedis=jedisPool.getResource();
			
			result=jedis.del(key);
			if (result==0){
				error="No key avalilable for delete";
			}else status="success";
			}
			}catch(Exception e){
			error = e.toString();
			} finally {
				if (jedis != null) {
			        jedis.close();}
				else if(jc != null){
					//jc.close();
				}
			}
		// pipeline
		IDataCursor pipelineCursor_1 = pipeline.getCursor();
		IDataUtil.put( pipelineCursor_1, "status", status );
		IDataUtil.put( pipelineCursor_1, "error", error );
		pipelineCursor_1.destroy();
		// --- <<IS-END>> ---

                
	}



	public static final void getAllCacheEntites (IData pipeline)
        throws ServiceException
	{
		// --- <<IS-START(getAllCacheEntites)>> ---
		// @sigtype java 3.5
		// [i] field:0:optional isClustered
		// [i] field:0:optional pattern
		// [o] field:0:required error
		// [o] record:1:required elements
		// [o] - field:0:required key
		// [o] - object:0:required value
		Jedis jedis = null;
		String error = null;
		final int SCAN_COUNT = 100;
		JedisCluster jc= null;
		Map<String, Object> result = new HashMap<>();
		
		// pipeline
		IDataCursor pipelineCursor = pipeline.getCursor();
			String	isClustered = IDataUtil.getString( pipelineCursor, "isClustered" );
			String	pattern = IDataUtil.getString( pipelineCursor, "pattern" );
			
		pipelineCursor.destroy();
		
		
		if(isClustered == null){
			//test
			String gv = null;
			try {
				 gv = GlobalVariablesManager.getInstance().getGlobalVariableValue("WxRedis","redisIsClustered").getValue();
				 if (gv == null){ isClustered = "false";}else {isClustered = gv;}
			} catch (GlobalVariablesException | PasswordManagerException e) {
				// TODO Auto-generated catch block
				e.printStackTrace();
				isClustered = "false";
			} 
		}
		try{
			if(isClustered.equalsIgnoreCase("true")){
				jc=	Redis.getRedisClusterInstance();
				
				// JedisCluster#getClusterNodes returns Map<String, ConnectionPool>
		        for (Map.Entry<String, ConnectionPool> entry : jc.getClusterNodes().entrySet()) {
		            try (Connection connection = entry.getValue().getResource();
							Jedis jedis1 = new Jedis(connection)) {
		                // only process master nodes
		                String roleInfo = jedis1.info("replication");
		                if (!roleInfo.contains("role:master")) {
		                    continue;
		                }
		
		                String cursor = ScanParams.SCAN_POINTER_START;
		                ScanParams scanParams = new ScanParams().count(SCAN_COUNT);
		                if (pattern != null && !pattern.isEmpty()) {
		                    scanParams.match(pattern);
		                }
		
		                do {
		                    ScanResult<String> scanResult = jedis1.scan(cursor, scanParams);
		                    for (String key : scanResult.getResult()) {
		                        try {
		                            Object value = RedisValueSerDeJson.deserialize(jedis1.get(key));
		                            if (value != null) {
		                                result.put(key, value);
		                            }
		                        } catch (Exception ignored) {
		                            // key may not belong to this slot, skip
		                        }
		                    }
		                    cursor = scanResult.getCursor();
		                } while (!cursor.equals(ScanParams.SCAN_POINTER_START));
		            }
		        }
			}else{
			
			JedisPool jedisPool=Redis.getRedisPool();
			jedis=jedisPool.getResource();
			String cursor = ScanParams.SCAN_POINTER_START;
		    ScanParams scanParams = new ScanParams().count(SCAN_COUNT);
		    if (pattern != null && !pattern.isEmpty()) {
		        scanParams.match(pattern);
		    }
		    do {
		        ScanResult<String> scanResult = jedis.scan(cursor, scanParams);
		        for (String key : scanResult.getResult()) {
		            Object value = RedisValueSerDeJson.deserialize(jedis.get(key));
		            if (value != null) {
		                result.put(key, value);
		            }
		        }
		        cursor = scanResult.getCursor();
		    } while (!cursor.equals(ScanParams.SCAN_POINTER_START));
			
			}
			}catch(Exception e){
			error = e.toString();
			} finally {
				if (jedis != null) {
			        jedis.close();}
				else if(jc != null){
					//jc.close();
				}
			}
		// pipeline
		IDataCursor pipelineCursor_1 = pipeline.getCursor();
		IDataUtil.put( pipelineCursor_1, "error", error );
		
		 // Convert map to IData[] list
		IData[] elements = new IData[result.size()];
		int i = 0;
		for (Map.Entry<String, Object> entry : result.entrySet()) {
		    IData item = IDataFactory.create();
		    IDataCursor c = item.getCursor();
		    IDataUtil.put(c, "key", entry.getKey());
		    IDataUtil.put(c, "value", entry.getValue());
		    c.destroy();
		    elements[i++] = item;
		}
		IDataUtil.put(pipelineCursor_1, "elements", elements);
		pipelineCursor_1.destroy();
		// --- <<IS-END>> ---

                
	}



	public static final void getAllKeys (IData pipeline)
        throws ServiceException
	{
		// --- <<IS-START(getAllKeys)>> ---
		// @sigtype java 3.5
		// [i] field:0:optional isClustered
		// [i] field:0:required pattern
		// [o] field:0:optional error
		// [o] field:0:optional status
		// [o] field:1:optional keys
		final int SCAN_COUNT = 100;
		JedisCluster jc = null;
		List<String> allKeys = new ArrayList<>();
		String error = null;
		String status = "failed";
		
		// --- Pipeline input ---
		IDataCursor pipelineCursor = pipeline.getCursor();
		String isClustered = IDataUtil.getString(pipelineCursor, "isClustered");
		String pattern = IDataUtil.getString(pipelineCursor, "pattern");
		pipelineCursor.destroy();
		
		// --- Resolve from GlobalVariables if not provided ---
		if (isClustered == null) {
		    try {
		        String gv = GlobalVariablesManager.getInstance()
		            .getGlobalVariableValue("WxRedis", "redisIsClustered").getValue();
		        isClustered = (gv == null ? "false" : gv);
		    } catch (GlobalVariablesException | PasswordManagerException e) {
		        isClustered = "false";
		        error = "Error fetching global variable: " + e.getMessage();
		    }
		}
		
		try {
		    // ---- Only proceed if pattern is valid ----
		    if (pattern != null && !pattern.isEmpty()) {
		        if ("true".equalsIgnoreCase(isClustered)) {
		            // --- Clustered Redis ---
		            jc = Redis.getRedisClusterInstance();
		
		            for (Map.Entry<String, ConnectionPool> entry : jc.getClusterNodes().entrySet()) {
		                try (Connection connection = entry.getValue().getResource();
		                     Jedis jedisNode = new Jedis(connection)) {
		
		                    // skip replicas
		                    String roleInfo = jedisNode.info("replication");
		                    if (!roleInfo.contains("role:master")) continue;
		
		                    String cursor = ScanParams.SCAN_POINTER_START;
		                    ScanParams scanParams = new ScanParams().count(SCAN_COUNT).match(pattern);
		
		                    do {
		                        ScanResult<String> scanResult = jedisNode.scan(cursor, scanParams);
		                        allKeys.addAll(scanResult.getResult());
		                        cursor = scanResult.getCursor();
		                    } while (!cursor.equals(ScanParams.SCAN_POINTER_START));
		                }
		            }
		        } else {
		            // --- Standalone Redis ---
		            JedisPool jedisPool = Redis.getRedisPool();
		            try (Jedis jedisStandalone = jedisPool.getResource()) {
		                String cursor = ScanParams.SCAN_POINTER_START;
		                ScanParams scanParams = new ScanParams().count(SCAN_COUNT).match(pattern);
		
		                do {
		                    ScanResult<String> scanResult = jedisStandalone.scan(cursor, scanParams);
		                    allKeys.addAll(scanResult.getResult());
		                    cursor = scanResult.getCursor();
		                } while (!cursor.equals(ScanParams.SCAN_POINTER_START));
		            }
		        }
		        status = "success";
		    } else {
		        error = "Pattern is null or empty. No keys retrieved.";
		    }
		} catch (Exception e) {
		    error = e.toString();
		}
		
		// --- Pipeline output ---
		IDataCursor pipelineCursor_1 = pipeline.getCursor();
		IDataUtil.put(pipelineCursor_1, "status", status);
		if (error != null) IDataUtil.put(pipelineCursor_1, "error", error);
		IDataUtil.put(pipelineCursor_1, "keys", allKeys.toArray(new String[0]));
		pipelineCursor_1.destroy();
		// --- <<IS-END>> ---

                
	}



	public static final void getCacheEntity (IData pipeline)
        throws ServiceException
	{
		// --- <<IS-START(getCacheEntity)>> ---
		// @sigtype java 3.5
		// [i] field:0:required key
		// [i] field:0:optional isClustered
		// [o] object:0:required value
		// [o] field:0:required error
		Jedis jedis = null;
		String error = null;
		Object value = null;
		JedisCluster jc= null;
		// pipeline
		IDataCursor pipelineCursor = pipeline.getCursor();
			String	key = IDataUtil.getString( pipelineCursor, "key" );
			String	isClustered = IDataUtil.getString( pipelineCursor, "isClustered" );
		pipelineCursor.destroy();
		if(isClustered == null){
			//test
			String gv = null;
			try {
				 gv = GlobalVariablesManager.getInstance().getGlobalVariableValue("WxRedis","redisIsClustered").getValue();
				 if (gv == null){ isClustered = "false";}else {isClustered = gv;}
			} catch (GlobalVariablesException | PasswordManagerException e) {
				// TODO Auto-generated catch block
				e.printStackTrace();
				isClustered = "false";
			} 
		}
		try{
			if(isClustered.equalsIgnoreCase("true")){
				jc=	Redis.getRedisClusterInstance();
				value=RedisValueSerDeJson.deserialize(jc.get(key));
			}else{
			
			JedisPool jedisPool=Redis.getRedisPool();
			jedis=jedisPool.getResource();
			
			value=RedisValueSerDeJson.deserialize(jedis.get(key));
			}
			}catch(Exception e){
			error = e.toString();
			} finally {
				if (jedis != null) {
			        jedis.close();}
				else if(jc != null){
					//jc.close();
				}
			}
		// pipeline
		IDataCursor pipelineCursor_1 = pipeline.getCursor();
		IDataUtil.put( pipelineCursor_1, "value", value );
		IDataUtil.put( pipelineCursor_1, "error", error );
		pipelineCursor_1.destroy();
		// --- <<IS-END>> ---

                
	}



	public static final void setCacheEntity (IData pipeline)
        throws ServiceException
	{
		// --- <<IS-START(setCacheEntity)>> ---
		// @sigtype java 3.5
		// [i] field:0:required key
		// [i] object:0:required value
		// [i] field:0:optional expiryMilliSec
		// [i] field:0:optional isClustered
		// [o] field:0:required status
		// [o] field:0:required error
		Jedis jedis = null;
		String error = null;
		String status = "failed";
		String host = null;
		JedisCluster jc= null;
		String jvalue= null;
		// pipeline
		IDataCursor pipelineCursor = pipeline.getCursor();
			String	key = IDataUtil.getString( pipelineCursor, "key" );
			Object	value = IDataUtil.get( pipelineCursor, "value" );
			String	expiryMilliSec = IDataUtil.getString( pipelineCursor, "expiryMilliSec" );
			String	isClustered = IDataUtil.getString( pipelineCursor, "isClustered" );	
		pipelineCursor.destroy();
		if(value != null){
		 jvalue = RedisValueSerDeJson.serialize(value);} 
		if(isClustered == null){
			//test
			String gv = null;
			try {
				 gv = GlobalVariablesManager.getInstance().getGlobalVariableValue("WxRedis","redisIsClustered").getValue();
				 
				 if (gv == null){ isClustered = "false";}else {isClustered = gv;}
			} catch (GlobalVariablesException | PasswordManagerException e) {
				// TODO Auto-generated catch block
				e.printStackTrace();
				isClustered = "false";
			} 
		}
		try{
			if(isClustered.equalsIgnoreCase("true")) {
			jc=	Redis.getRedisClusterInstance();
			if(expiryMilliSec != null){
				
				long milliseconds = Long.parseLong(expiryMilliSec);
				
				jc.psetex(key, milliseconds, jvalue);
			
			} else {
				jc.set(key, jvalue);
				}
			status = "success";
			} else{
			JedisPool jedisPool=Redis.getRedisPool();
			jedis=jedisPool.getResource();
			if(expiryMilliSec != null){
				
				long milliseconds = Long.parseLong(expiryMilliSec);
				
				jedis.psetex(key, milliseconds, jvalue);
			
			} else {
				jedis.set(key, jvalue);
				}
			status = "success";
			}
			//System.out.println("result "+jedis.get("test"));
			//System.out.println("log "+Redis.getPoolCurrentUsage());
		
		}catch(Exception e){
			error= e.toString();
		} finally {
			if (jedis != null) {
		        jedis.close();}
			else if(jc != null){
				//jc.close();
			}
			
		}
		// pipeline
		IDataCursor pipelineCursor_1 = pipeline.getCursor();
		IDataUtil.put( pipelineCursor_1, "status", status );
		IDataUtil.put( pipelineCursor_1, "error", error );
		IDataUtil.put( pipelineCursor_1, "host", host );
		pipelineCursor_1.destroy();
		// --- <<IS-END>> ---

                
	}

	// --- <<IS-START-SHARED>> ---
	// Put this in your package's Shared area (or as a shared Java class)
	
	public final class RedisValueSerDeJson {
	
	    // Thread-safe when configured once and not mutated
	    private static final ObjectMapper MAPPER = new ObjectMapper();
	
	    // Sentinel helps ensure a plain string that "looks like" our wrapper JSON isn't misread as one
	    private static final boolean USE_WRAPPER_SENTINEL = false;
	    private static final String SENT_KEY = "_wm";
	    private static final String SENT_VAL = "1";
	
	    private RedisValueSerDeJson() {}
	
	    /**
	     * Convert a value to a text string to store in Redis.
	     * - String -> plain (no wrapper)
	     * - Others -> JSON wrapper { "_t": <type>, "_v": <value> }
	     */
	    public static String serialize(Object value) {
	        if (value == null) {
	            // Policy: return null (caller may DEL the key)
	            return null;
	        }
	
	        try {
	            // Store strings as-is (no wrapper)
	            if (value instanceof String) {
	                return (String) value;
	            }
	
	            ObjectNode root = MAPPER.createObjectNode();
	            if (USE_WRAPPER_SENTINEL) root.put(SENT_KEY, SENT_VAL);
	
	            // IData \u2192 JSON object
	            if (value instanceof IData) {
	                IDataJSONCoder coder = new IDataJSONCoder();
	                ByteArrayOutputStream baos = new ByteArrayOutputStream();
	                coder.encode(baos, (IData) value);
	                JsonNode idataNode = MAPPER.readTree(baos.toByteArray());
	
	                root.put("_t", "idata_json");
	                root.set("_v", idataNode);
	                return MAPPER.writeValueAsString(root);
	            }
	
	            
	            // byte[] (Base64)
	            if (value instanceof byte[]) {
	                String b64 = Base64.getEncoder().encodeToString((byte[]) value);
	                root.put("_t", "bytes_b64");
	                root.put("_v", b64);
	                return MAPPER.writeValueAsString(root);
	            }
	
	            // java.util.Date (epoch millis)
	            if (value instanceof Date) {
	                root.put("_t", "date_epoch_ms");
	                root.put("_v", ((Date) value).getTime());
	                return MAPPER.writeValueAsString(root);
	            }
	
	            // Primitives / boxed
	            if (value instanceof Boolean) {
	                root.put("_t", "boolean");
	                root.put("_v", (Boolean) value);
	                return MAPPER.writeValueAsString(root);
	            }
	            if (value instanceof Byte) {
	                root.put("_t", "byte");
	                root.put("_v", ((Byte) value).intValue());
	                return MAPPER.writeValueAsString(root);
	            }
	            if (value instanceof Short) {
	                root.put("_t", "short");
	                root.put("_v", ((Short) value).intValue());
	                return MAPPER.writeValueAsString(root);
	            }
	            if (value instanceof Integer) {
	                root.put("_t", "int");
	                root.put("_v", (Integer) value);
	                return MAPPER.writeValueAsString(root);
	            }
	            if (value instanceof Long) {
	                root.put("_t", "long");
	                root.put("_v", (Long) value);
	                return MAPPER.writeValueAsString(root);
	            }
	            if (value instanceof Float) {
	                // as string to preserve NaN/Inf precisely
	                root.put("_t", "float");
	                root.put("_v", value.toString());
	                return MAPPER.writeValueAsString(root);
	            }
	            if (value instanceof Double) {
	                root.put("_t", "double");
	                root.put("_v", value.toString());
	                return MAPPER.writeValueAsString(root);
	            }
	            if (value instanceof BigInteger) {
	                root.put("_t", "bigint");
	                root.put("_v", value.toString());
	                return MAPPER.writeValueAsString(root);
	            }
	            if (value instanceof BigDecimal) {
	                root.put("_t", "bigdec");
	                root.put("_v", value.toString());
	                return MAPPER.writeValueAsString(root);
	            }
	            if (value instanceof Character) {
	                root.put("_t", "char");
	                root.put("_v", value.toString());
	                return MAPPER.writeValueAsString(root);
	            }
	
	           else {
	    // \uD83D\uDD25 Fallback for any non-predefined type
	    try {
	    	root.put("_t", value.getClass().getName());  // store fully qualified class
	    	root.put("_v", MAPPER.writeValueAsString(value)); // JSON representation
	    	return MAPPER.writeValueAsString(root);
	    } catch (JsonProcessingException e) {
	        throw new RuntimeException("Serialization failed for type: " + value.getClass().getName(), e);
	    }
	}
	
	        } catch (Exception e) {
	            throw new RuntimeException("Serialization failed", e);
	        }
	    }
	
	    /**
	     * Rebuild original object from stored text.
	     * - If not our wrapper -> return as plain String
	     * - If wrapper -> return the correct type (IData, IData[], String[], String[][], byte[], Date, primitives)
	     */
	    public static Object deserialize(String storedValue) {
	        if (storedValue == null) return null;
	
	        try {
	            JsonNode root = MAPPER.readTree(storedValue);
	
	            // If not an object or missing _t, it's just a plain string (even if JSON-looking)
	            if (!root.isObject() || !root.has("_t")) return storedValue;
	
	            if (USE_WRAPPER_SENTINEL) {
	                JsonNode sent = root.get(SENT_KEY);
	                if (sent == null || !SENT_VAL.equals(sent.asText())) {
	                    // Not our wrapper; treat as plain string
	                    return storedValue;
	                }
	            }
	
	            String t = root.get("_t").asText();
	            JsonNode v = root.get("_v");
	
	            switch (t) {
	                case "idata_json": {
	                    IDataJSONCoder coder = new IDataJSONCoder();
	                    byte[] bytes = MAPPER.writeValueAsBytes(v);
	                    try (ByteArrayInputStream bais = new ByteArrayInputStream(bytes)) {
	                        return coder.decode(bais);
	                    }
	                }
	
	               
	
	                case "bytes_b64": {
	                    String b64 = v.asText();
	                    return Base64.getDecoder().decode(b64);
	                }
	
	                case "date_epoch_ms": {
	                    long epoch = v.asLong();
	                    return new Date(epoch);
	                }
	                
	                case "boolean": return v.asBoolean();
	                case "byte":    return (byte) v.asInt();
	                case "short":   return (short) v.asInt();
	                case "int":     return v.asInt();
	                case "long":    return v.asLong();
	                case "float":   return Float.valueOf(v.asText());
	                case "double":  return Double.valueOf(v.asText());
	                case "bigint":  return new BigInteger(v.asText());
	                case "bigdec":  return new BigDecimal(v.asText());
	                case "char": {
	                    String s = v.asText();
	                    return s.isEmpty() ? null : s.charAt(0);
	                }
	
	                default:
	    // \uD83D\uDD25 Fallback for unknown object types
	    try {
	        Class<?> clazz = Class.forName(t);
	        return MAPPER.readValue(v.toString(), clazz);
	    } catch (Exception e) {
	        throw new RuntimeException("Deserialization failed for type: " + t, e);
	    }
	
	            }
	        } catch (Exception parseFailed) {
	            // Not JSON or not our wrapper => plain String
	            return storedValue;
	        }
	    }
	}
		
	// --- <<IS-END-SHARED>> ---
}

