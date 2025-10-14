app.service('myserv', function() {
          this.getServiceList = function () {
    return [{"serviceName":"WxRedis.services.cache:getAllCacheEntites","description":"redis.isClustered global variable should be set.","serviceinputs":[{"inputName":"isClustered","inputType":"String","inputComments":"no comment","required":false,"wrapperType":"--"},{"inputName":"pattern","inputType":"String","inputComments":"no comment","required":false,"wrapperType":"--"}],"serviceoutputs":[{"outputName":"error","outputType":"String","outputComments":"no comment","required":true,"wrapperType":"--"},{"outputName":"elements","outputType":"Document List","outputComments":"no comment","required":true,"wrapperType":"--"}]},{"serviceName":"WxRedis.services.cache:getCacheEntity","description":"redis.isClustered global variable should be set.","serviceinputs":[{"inputName":"key","inputType":"String","inputComments":"no comment","required":true,"wrapperType":"--"},{"inputName":"isClustered","inputType":"String","inputComments":"no comment","required":false,"wrapperType":"--"}],"serviceoutputs":[{"outputName":"value","outputType":"String","outputComments":"no comment","required":true,"wrapperType":"--"},{"outputName":"error","outputType":"String","outputComments":"no comment","required":true,"wrapperType":"--"}]}];
}
this.getISEndpoint = function() { 
 return 'http://IBM-919VG24.in.ibm.com:5555/';
}
this.getAPIList = function() { 
 return [];
}
this.getCreatedTime = function() { 
 return "21-08-2025 16:01:12 IST";
}
this.getPackageInfo = function(){
 return{"packageName":"WxRedis","displayName":"","status":"Development","tags":[""],"createdDate":"07-08-2025 16:40:51 IST","version":"2.0","buildNumber":"","description":""};
}
});
