package WxRedis;

// -----( IS Java Code Template v1.2

import com.wm.data.*;
import com.wm.util.Values;
import com.wm.app.b2b.server.Service;
import com.wm.app.b2b.server.ServiceException;
// --- <<IS-START-IMPORTS>> ---
import com.wm.passman.PasswordManagerException;
import com.wm.app.b2b.server.globalvariables.GlobalVariablesException;
import com.wm.app.b2b.server.globalvariables.GlobalVariablesManager;
// --- <<IS-END-IMPORTS>> ---

public final class utils

{
	// ---( internal utility methods )---

	final static utils _instance = new utils();

	static utils _newInstance() { return new utils(); }

	static utils _cast(Object o) { return (utils)o; }

	// ---( server methods )---




	public static final void updateGlobalVariable (IData pipeline)
        throws ServiceException
	{
		// --- <<IS-START(updateGlobalVariable)>> ---
		// @sigtype java 3.5
		// [i] field:0:required variableName
		// [i] field:0:required variableValue
		// [i] field:0:required isSecure
		// [o] field:0:required status
		// pipeline
		IDataCursor pipelineCursor = pipeline.getCursor();
			String	variableName = IDataUtil.getString( pipelineCursor, "variableName" );
			String	variableValue = IDataUtil.getString( pipelineCursor, "variableValue" );
			String	isSecure = IDataUtil.getString( pipelineCursor, "isSecure" );
		pipelineCursor.destroy();
		
		String status=null;
		
		
		try {
			
			 GlobalVariablesManager.getInstance().editGlobalVariable("WxRedis",variableName,variableValue,Boolean.parseBoolean(isSecure));
			 status="success";
		} catch (Exception  e) {
			// TODO Auto-generated catch block
			status="failed";
			
		}
		// pipeline
				IDataCursor pipelineCursor_1 = pipeline.getCursor();
				IDataUtil.put( pipelineCursor_1, "status", status );
				pipelineCursor_1.destroy();
		// --- <<IS-END>> ---

                
	}
}

