package WxRedis.services;

// -----( IS Java Code Template v1.2

import com.wm.data.*;
import com.wm.util.Values;
import com.wm.app.b2b.server.Service;
import com.wm.app.b2b.server.ServiceException;
// --- <<IS-START-IMPORTS>> ---
import com.wm.app.b2b.server.cm.admin.SecureConnectionAlias;
import com.wm.passman.PasswordManagerException;
import com.wm.security.SSLTrustManager;
import com.wm.security.keystore.ISKeyStoreManager;
import com.wm.app.b2b.server.globalvariables.GlobalVariablesException;
import com.wm.app.b2b.server.globalvariables.GlobalVariablesManager;
import redistools.Redis;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisCluster;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.*;
import java.io.FileInputStream;
import java.net.Socket;
import java.security.KeyStore;
import java.security.Principal;
import java.security.PrivateKey;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
// --- <<IS-END-IMPORTS>> ---

public final class pool

{
	// ---( internal utility methods )---

	final static pool _instance = new pool();

	static pool _newInstance() { return new pool(); }

	static pool _cast(Object o) { return (pool)o; }

	// ---( server methods )---




	public static final void dropRedisPool (IData pipeline)
        throws ServiceException
	{
		// --- <<IS-START(dropRedisPool)>> ---
		// @sigtype java 3.5
		Redis.dropPool();
			
		// --- <<IS-END>> ---

                
	}



	public static final void getStats (IData pipeline)
        throws ServiceException
	{
		// --- <<IS-START(getStats)>> ---
		// @sigtype java 3.5
		// [o] field:0:required log
		// pipeline
		
		// pipeline
		String isClustered= null;
		IDataCursor pipelineCursor = pipeline.getCursor();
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
		IDataUtil.put( pipelineCursor, "log", Redis.getPoolCurrentUsage(Boolean.parseBoolean(isClustered)) );
		
		}catch (Exception e){
			IDataUtil.put( pipelineCursor, "log", e.getLocalizedMessage().toString() );
			
		}
		pipelineCursor.destroy();
		// --- <<IS-END>> ---

                
	}



	public static final void healthCheck (IData pipeline)
        throws ServiceException
	{
		// --- <<IS-START(healthCheck)>> ---
		// @sigtype java 3.5
		// [i] field:0:optional isClustered
		// [o] field:0:optional status
		// [o] field:0:optional error
		IDataCursor pipelineCursor = pipeline.getCursor();
		    String isClustered = IDataUtil.getString(pipelineCursor, "isClustered");
		    pipelineCursor.destroy();
		
		    String status = "FAILED";
		    String error = null;
		
		    Jedis jedis = null;
		    JedisCluster jc = null;
		
		    try {
		        if (isClustered == null) {
		            // fallback to Global Variable if not passed
		            try {
		                String gv = GlobalVariablesManager.getInstance()
		                        .getGlobalVariableValue("WxRedis", "redisIsClustered")
		                        .getValue();
		                isClustered = (gv == null) ? "false" : gv;
		            } catch (Exception e) {
		                isClustered = "false";
		            }
		        }
		
		        if ("true".equalsIgnoreCase(isClustered)) {
		            // Cluster mode
		            jc = Redis.getRedisClusterInstance();
		            String reply = jc.ping();
		            if ("PONG".equalsIgnoreCase(reply)) {
		                status = "SUCCESS";
		            } else {
		                error = "Unexpected reply: " + reply;
		            }
		        } else {
		            // Standalone mode
		            JedisPool jedisPool = Redis.getRedisPool();
		            jedis = jedisPool.getResource();
		            String reply = jedis.ping();
		            if ("PONG".equalsIgnoreCase(reply)) {
		                status = "SUCCESS";
		            } else {
		                error = "Unexpected reply: " + reply;
		            }
		        }
		    } catch (Exception e) {
		        error = e.getMessage();
		    } finally {
		        if (jedis != null) {
		            jedis.close();
		        }
		        // Do not close jc (cluster is meant to live for JVM lifetime)
		    }
		
		    IDataCursor pipelineCursor_1 = pipeline.getCursor();
		    IDataUtil.put(pipelineCursor_1, "status", status);
		    IDataUtil.put(pipelineCursor_1, "error", error);
		    pipelineCursor_1.destroy();
		// --- <<IS-END>> ---

                
	}



	public static final void initRedis (IData pipeline)
        throws ServiceException
	{
		// --- <<IS-START(initRedis)>> ---
		// @sigtype java 3.5
		// [i] field:0:required host
		// [i] field:0:required port
		// [i] field:0:required username
		// [i] field:0:required password
		// [i] field:0:required connectTimeout
		// [i] field:0:required operationTimeout
		// [i] field:0:required minConns
		// [i] field:0:required maxIdleConns
		// [i] field:0:required maxConns
		// [i] field:0:optional isClustered
		// [i] field:0:optional useSSL
		// [i] field:0:optional keystoreAlias
		// [i] field:0:optional keystoreKeyAlias
		// [i] field:0:optional truststoreAlias
		// [i] field:0:optional keystorePassword
		// [i] field:0:optional keystoreKeyAliasPassword
		// [o] field:0:required host1
		SSLSocketFactory sslSocketFactory = null;
		// pipeline
		IDataCursor pipelineCursor = pipeline.getCursor();
			String	host = IDataUtil.getString( pipelineCursor, "host" );
			String	port = IDataUtil.getString( pipelineCursor, "port" );
			String	username = IDataUtil.getString( pipelineCursor, "username" );
			String	password = IDataUtil.getString( pipelineCursor, "password" );
			String	connectTimeout = IDataUtil.getString( pipelineCursor, "connectTimeout" );
			String	operationTimeout = IDataUtil.getString( pipelineCursor, "operationTimeout" );
			String	maxConns = IDataUtil.getString( pipelineCursor, "maxConns" );
			String	maxIdleConns = IDataUtil.getString( pipelineCursor, "maxIdleConns" );
			String	minConns = IDataUtil.getString( pipelineCursor, "minConns" );
			String	isClustered = IDataUtil.getString( pipelineCursor, "isClustered" );
			String	useSSL = IDataUtil.getString( pipelineCursor, "useSSL" );
			String	keystoreAlias = IDataUtil.getString( pipelineCursor, "keystoreAlias" );
			String	keystoreKeyAlias = IDataUtil.getString( pipelineCursor, "keystoreKeyAlias" );
			String	truststoreAlias = IDataUtil.getString( pipelineCursor, "truststoreAlias" );
			String keystorePassword = IDataUtil.getString( pipelineCursor, "keystorePassword" );
		    String keystoreKeyAliasPassword = IDataUtil.getString( pipelineCursor, "keystoreKeyAliasPassword" );
		pipelineCursor.destroy();
		
		// pipeline
		int p = Integer.parseInt(port);
		int connTOut = Integer.parseInt(connectTimeout);
		int oppTOut = Integer.parseInt(operationTimeout);
		int maConn =Integer.parseInt(maxConns);
		int maIConn =Integer.parseInt(maxIdleConns);
		int miConn =Integer.parseInt(minConns);
		
		boolean ssl=false;
		if(useSSL != null){
			 ssl= Boolean.parseBoolean(useSSL);
			 if(ssl == true){
				  sslSocketFactory=getSSLFactoryFromISAliases(keystoreAlias,keystoreKeyAlias,truststoreAlias,keystorePassword,keystoreKeyAliasPassword);
		
				  
			 }
		} 
		
		//JedisPool jedisPool = null ;
		Jedis jedis = null ;
		Redis.initializeSettings(host, p,username, password, connTOut, oppTOut, miConn,maIConn, maConn,ssl,sslSocketFactory);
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
		if (isClustered.equalsIgnoreCase("true")){
			JedisCluster jedisCluster =Redis.getRedisCluster();
			Redis.setRedisClusterInstance(jedisCluster);
		}else{
			
			
			
			JedisPool jedisPool = Redis.getPoolInstance();
			
			Redis.setPool(jedisPool); 
			
		}		
			// input
			IData input = IDataFactory.create();
			IDataCursor inputCursor = input.getCursor();
			IDataUtil.put( inputCursor, "message", "---------Redis Client Startup: "+Redis.getHost()+" "+Redis.getPoolCurrentUsage(Boolean.parseBoolean(isClustered))+"------------" );
			IDataUtil.put( inputCursor, "function", null );
			IDataUtil.put( inputCursor, "level", "Info"  );
			inputCursor.destroy();
		
			// output
			IData 	output = IDataFactory.create();
			
			try{
				output = Service.doInvoke( "pub.flow", "debugLog", input );
			}catch( Exception e){e.printStackTrace();}
		
		}catch( Exception e){e.printStackTrace();}finally{
		
		
			
		}
		// pipeline
		IDataCursor pipelineCursor_1 = pipeline.getCursor();
		IDataUtil.put( pipelineCursor_1, "host1", Redis.getHost() );
		pipelineCursor_1.destroy();
		// --- <<IS-END>> ---

                
	}

	// --- <<IS-START-SHARED>> ---
	// === AliasSpecificKeyManager ===
	public static class AliasSpecificKeyManager implements X509KeyManager {
	    private final X509KeyManager baseKeyManager;
	    private final String keyAlias;
	
	    public AliasSpecificKeyManager(X509KeyManager baseKeyManager, String keyAlias) {
	        this.baseKeyManager = baseKeyManager;
	        this.keyAlias = keyAlias;
	    }
	
	    @Override
	    public String[] getClientAliases(String keyType, Principal[] issuers) {
	        return new String[]{keyAlias};
	    }
	
	    @Override
	    public String chooseClientAlias(String[] keyType, Principal[] issuers, Socket socket) {
	        return keyAlias;
	    }
	
	    @Override
	    public String[] getServerAliases(String keyType, Principal[] issuers) {
	        return new String[]{keyAlias};
	    }
	
	    @Override
	    public String chooseServerAlias(String keyType, Principal[] issuers, Socket socket) {
	        return keyAlias;
	    }
	
	    @Override
	    public X509Certificate[] getCertificateChain(String alias) {
	        return baseKeyManager.getCertificateChain(keyAlias);
	    }
	
	    @Override
	    public PrivateKey getPrivateKey(String alias) {
	        return baseKeyManager.getPrivateKey(keyAlias);
	    }
	}
	
	 // === IS SSL Util ===
	/**
	 * Creates SSLSocketFactory for TLS/mTLS using IS-managed truststore and keystore.
	 *
	 * @param trustStoreAlias   Truststore alias configured in IS (unlocked automatically, no password needed)
	 * @param keyStoreAlias     Keystore alias configured in IS
	 * @param keyStorePassword  Password for the keystore
	 * @param keyPassword       Password for the key entry (for JKS may differ, for PKCS12 usually same as keystore password)
	 * @param keyAlias          Specific key alias inside keystore (optional)
	 */
	public static class ISSSLUtil {
	
	    public static SSLSocketFactory createSSLSocketFactory(String trustStoreAlias, String keyStoreAlias, String keyAlias,
	            String keyStorePassword,
	            String keyPassword) throws Exception {
	
	        ISKeyStoreManager mgr = ISKeyStoreManager.getInstance();
	     // --- Trust store (REQUIRED) ---
	        if (trustStoreAlias == null || trustStoreAlias.isEmpty()) {
	          throw new IllegalStateException("Truststore alias is empty (refusing to use JVM default truststore).");
	        }
	        // ---- Load Trust Store ----
	        TrustManager[] trustManagers = null;
	        if (trustStoreAlias != null && !trustStoreAlias.isEmpty()) {
	        	KeyStore  trustStore = mgr.getTrustStore(trustStoreAlias);
	        	 if (trustStore == null) {
	        	      throw new IllegalStateException("Truststore alias '" + trustStoreAlias + "' not found/loaded in IS.");
	        	    }
	            TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
	            tmf.init(trustStore);
	            trustManagers = tmf.getTrustManagers();
	        }
	
	        // ---- Load Key Store (only if mTLS) ----
	        KeyManager[] keyManagers = null;
	        if (keyStoreAlias != null && !keyStoreAlias.isEmpty()) {
	            KeyStore keyStore = mgr.getKeyStore(keyStoreAlias);
	            String storeType = keyStore.getType(); // "JKS" or "PKCS12"
	
	            // Pick correct key password
	            char[] keyPwd;
	            if ("JKS".equalsIgnoreCase(storeType)) {
	                // JKS \u2192 alias password may differ from keystore password
	                keyPwd = (keyPassword != null && !keyPassword.isEmpty())
	                        ? keyPassword.toCharArray()
	                        : keyStorePassword.toCharArray();
	            } else {
	                // PKCS12 \u2192 alias password is always same as keystore password
	                keyPwd = keyStorePassword.toCharArray();
	            }
	            KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
	            kmf.init(keyStore, keyPwd); // null if IS already unlocked
	
	            keyManagers = kmf.getKeyManagers();
	
	            // If a specific key alias is given, wrap with AliasSpecificKeyManager
	            if (keyAlias != null && !keyAlias.isEmpty()) {
	                for (int i = 0; i < keyManagers.length; i++) {
	                    if (keyManagers[i] instanceof X509KeyManager) {
	                        keyManagers[i] = new AliasSpecificKeyManager((X509KeyManager) keyManagers[i], keyAlias);
	                    }
	                }
	            }
	        }
	
	        // ---- Create SSLContext ----
	        SSLContext sslContext = SSLContext.getInstance("TLS");
	        sslContext.init(keyManagers, trustManagers, new SecureRandom());
	
	        return sslContext.getSocketFactory();
	    }
	}
	
	// Shortcut method for use in services
	public static SSLSocketFactory getSSLFactoryFromISAliases(
	        String keystoreAlias,
	        String keystoreKeyAlias,
	        String truststoreAlias,
	        String keyStorePassword,
	        String keyStoreKeyAliasPassword
	) throws ServiceException {
	    try {
	    	
	        return ISSSLUtil.createSSLSocketFactory(truststoreAlias, keystoreAlias, keystoreKeyAlias,keyStorePassword,keyStoreKeyAliasPassword);
	    } catch (Exception e) {
	        throw new ServiceException(e);
	    }
	}
	
		
	// --- <<IS-END-SHARED>> ---
}

