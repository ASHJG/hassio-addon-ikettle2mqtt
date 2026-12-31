var mqtt = require('mqtt');var mqtt = require('mqtt');
var Promise = require('bluebird');
var iKettle = require('smarter-devices-promise').iKettle;
var fs = require('fs');

function log(msg) {
  console.log("[" + new Date().toISOString() + "] " + msg);
}

function logError(msg, err) {
  console.error("[" + new Date().toISOString() + "] " + msg, err || "");
}

// Exit cleanly on unhandled errors so Home Assistant Supervisor Watchdog restarts the add-on
process.on('uncaughtException', function(err) {
  logError("Uncaught exception, exiting:", err);
  process.exit(1);
});

process.on('unhandledRejection', function(reason) {
  logError("Unhandled promise rejection, exiting:", reason);
  process.exit(1);
});

var hassio_options = {};

if (fs.existsSync('/data/options.json')) {
  hassio_options = JSON.parse(fs.readFileSync('/data/options.json', 'utf8'));
  log("Loaded hassio config...");
} else if (fs.existsSync('./dev_options.json')) {
  hassio_options = JSON.parse(fs.readFileSync('./dev_options.json', 'utf8'));
  log("Loaded development config...");
} else {
  logError("No config found! Please configure in hassio or provide dev_options.json.");
  process.exit(1);
}

var discoveryPrefix = hassio_options.discoveryPrefix || "homeassistant";
var mqttServer = hassio_options.mqttHost || "localhost";
var host = hassio_options.kettleIP;
var kettleName = hassio_options.kettleName;
var uniqueKettleID = hassio_options.kettleUniqueID;
var waterLevelOffset = Number(hassio_options.waterLevelOffset || 0);
var minWaterLevelLiters = Number(hassio_options.minWaterLevelLiters || 0.3);
var mugSizeLiters = Number(hassio_options.mugSizeLiters || 0.25);
var recentLevels = [];
var MAX_SAMPLES = 5;

// Support both comma-separated string ("70,80,90,100"), single number (90), or array ([70, 80, 90, 100])
var rawTemps = hassio_options.additionalTemperatures;
var additionalTemperatures = Array.isArray(rawTemps)
  ? rawTemps
  : (rawTemps !== undefined && rawTemps !== null && rawTemps !== ""
      ? String(rawTemps).split(",").map(function(t) { return parseInt(t.trim(), 10); }).filter(function(n) { return !isNaN(n); })
      : []);

log("Using waterLevelOffset: " + waterLevelOffset + ", minWaterLevelLiters: " + minWaterLevelLiters + ", mugSizeLiters: " + mugSizeLiters);

// Check if enough data to actually start up
if (!host || host === "your_ip_here" || !kettleName || !uniqueKettleID || !mqttServer) {
  logError("Not enough configuration to start, please check configuration.");
  process.exit(1);
}

var baseTopic = `iKettle/${uniqueKettleID}`;
var availabilityTopic = `${baseTopic}/availability`;
var commandTopic = `${baseTopic}/command`;

var heatingTo = 0;
var targetTemp = 100;
var keepWarmMinutes = 0;
var currentWaterLevel = 0;
var isOnBase = false;
var hasStatus = false;
var lastStatusAt = Date.now();
var STALE_TIMEOUT_MS = 3 * 60 * 1000; // Exit if no statusMessage for 3 minutes

var deviceInfo = {
  "identifiers": [uniqueKettleID],
  "name": kettleName,
  "manufacturer": "Smarter",
  "model": "iKettle 2.0"
};

var mqttOptions = {
  clientId: `iKettle2mqtt_${uniqueKettleID}`,
  clean: true,
  will: {
    topic: availabilityTopic,
    payload: "offline",
    qos: 1,
    retain: true
  }
};

if (hassio_options.mqttUser) {
  mqttOptions.username = hassio_options.mqttUser;
  mqttOptions.password = hassio_options.mqttPassword;
}

var client = mqtt.connect("mqtt://" + mqttServer, mqttOptions);

function publishDiscovery() {
  if (hassio_options.discoveryEnabled != true) return;

  var messageOptions = { retain: true, qos: 1 };

  // Main boil switch
  var config = {
    "name": "Boil",
    "unique_id": uniqueKettleID,
    "payload_off": "stopHeating",
    "payload_on": "startHeating",
    "state_off": "off",
    "state_on": "on",
    "command_topic": commandTopic,
    "state_topic": `${baseTopic}/heating`,
    "availability_topic": availabilityTopic,
    "icon": "mdi:kettle",
    "device": deviceInfo
  };
  client.publish(`${discoveryPrefix}/switch/iKettle_${uniqueKettleID}/config`, JSON.stringify(config), messageOptions);

  // Additional temperature preset switches
  additionalTemperatures.forEach(function(element) {
    var tempConfig = {
      "name": `${element}°C`,
      "unique_id": `${uniqueKettleID}_${element}`,
      "payload_off": "stopHeating",
      "payload_on": `startHeatingCustom:${element}`,
      "state_off": "0",
      "state_on": `${element}`,
      "command_topic": commandTopic,
      "state_topic": `${baseTopic}/heatingTo`,
      "availability_topic": availabilityTopic,
      "icon": "mdi:kettle",
      "device": deviceInfo
    };
    client.publish(`${discoveryPrefix}/switch/iKettle_${uniqueKettleID}_${element}/config`, JSON.stringify(tempConfig), messageOptions);
  });

  // Temperature sensor
  var tempSensorConfig = {
    "name": "Temperature",
    "unique_id": `${uniqueKettleID}_temperature`,
    "state_topic": `${baseTopic}/temperature`,
    "availability_topic": availabilityTopic,
    "unit_of_measurement": "°C",
    "device_class": "temperature",
    "state_class": "measurement",
    "device": deviceInfo
  };
  client.publish(`${discoveryPrefix}/sensor/iKettle_${uniqueKettleID}_temperature/config`, JSON.stringify(tempSensorConfig), messageOptions);

  // On base binary sensor
  var baseSensorConfig = {
    "name": "On Base",
    "unique_id": `${uniqueKettleID}_base`,
    "state_topic": `${baseTopic}/onBase`,
    "availability_topic": availabilityTopic,
    "payload_off": "false",
    "payload_on": "true",
    "device": deviceInfo
  };
  client.publish(`${discoveryPrefix}/binary_sensor/iKettle_${uniqueKettleID}_base/config`, JSON.stringify(baseSensorConfig), messageOptions);

  // Water level sensor
  var levelSensorConfig = {
    "name": "Water Level",
    "unique_id": `${uniqueKettleID}_waterlevelLiters`,
    "state_topic": `${baseTopic}/waterlevelLiters`,
    "availability_topic": availabilityTopic,
    "unit_of_measurement": "L",
    "device_class": "water",
    "state_class": "measurement",
    "device": deviceInfo
  };
  client.publish(`${discoveryPrefix}/sensor/iKettle_${uniqueKettleID}/config`, JSON.stringify(levelSensorConfig), messageOptions);

  // Filtered water level sensor
  var filteredLevelConfig = {
    "name": "Water Level (Filtered)",
    "unique_id": `${uniqueKettleID}_waterlevel_filtered`,
    "state_topic": `${baseTopic}/waterlevelFiltered`,
    "availability_topic": availabilityTopic,
    "unit_of_measurement": "L",
    "device_class": "water",
    "state_class": "measurement",
    "device": deviceInfo
  };
  client.publish(`${discoveryPrefix}/sensor/iKettle_${uniqueKettleID}_filtered/config`, JSON.stringify(filteredLevelConfig), messageOptions);

  // Water level in mugs sensor
  var mugsConfig = {
    "name": "Water Level (Mugs)",
    "unique_id": `${uniqueKettleID}_waterlevel_mugs`,
    "state_topic": `${baseTopic}/waterlevelMugs`,
    "availability_topic": availabilityTopic,
    "unit_of_measurement": "mugs",
    "icon": "mdi:coffee",
    "state_class": "measurement",
    "device": deviceInfo
  };
  client.publish(`${discoveryPrefix}/sensor/iKettle_${uniqueKettleID}_mugs/config`, JSON.stringify(mugsConfig), messageOptions);

  // Connected binary sensor
  var isConnectedConfig = {
    "name": "Connected",
    "unique_id": `${uniqueKettleID}_connected`,
    "state_topic": `${baseTopic}/isConnected`,
    "availability_topic": availabilityTopic,
    "payload_off": "false",
    "payload_on": "true",
    "device_class": "connectivity",
    "device": deviceInfo
  };
  client.publish(`${discoveryPrefix}/binary_sensor/iKettle_${uniqueKettleID}_connected/config`, JSON.stringify(isConnectedConfig), messageOptions);

  // Target temperature slider (50–100°C)
  var targetTempConfig = {
    "name": "Target Temperature",
    "unique_id": `${uniqueKettleID}_target_temp`,
    "command_topic": `${baseTopic}/targetTemp/set`,
    "state_topic": `${baseTopic}/targetTemp`,
    "availability_topic": availabilityTopic,
    "min": 50,
    "max": 100,
    "step": 5,
    "unit_of_measurement": "°C",
    "mode": "slider",
    "icon": "mdi:thermometer",
    "device": deviceInfo
  };
  client.publish(`${discoveryPrefix}/number/iKettle_${uniqueKettleID}_target_temp/config`, JSON.stringify(targetTempConfig), messageOptions);

  // Keep warm duration slider (0–40 min)
  var keepWarmConfig = {
    "name": "Keep Warm",
    "unique_id": `${uniqueKettleID}_keep_warm`,
    "command_topic": `${baseTopic}/keepWarm/set`,
    "state_topic": `${baseTopic}/keepWarm`,
    "availability_topic": availabilityTopic,
    "min": 0,
    "max": 40,
    "step": 5,
    "unit_of_measurement": "min",
    "mode": "slider",
    "icon": "mdi:timer-outline",
    "device": deviceInfo
  };
  client.publish(`${discoveryPrefix}/number/iKettle_${uniqueKettleID}_keep_warm/config`, JSON.stringify(keepWarmConfig), messageOptions);

  log("Published Home Assistant auto-discovery configs.");
}

client.on("connect", function() {
  log("MQTT connected");
  client.publish(availabilityTopic, "online", { retain: true, qos: 1 });
  client.subscribe(commandTopic, { qos: 1 });
  client.subscribe(`${baseTopic}/targetTemp/set`, { qos: 1 });
  client.subscribe(`${baseTopic}/keepWarm/set`, { qos: 1 });
  client.publish(`${baseTopic}/targetTemp`, `${targetTemp}`, { retain: true, qos: 1 });
  client.publish(`${baseTopic}/keepWarm`, `${keepWarmMinutes}`, { retain: true, qos: 1 });
  publishDiscovery();
});

client.on("error", function(error) {
  logError("MQTT error, exiting:", error);
  process.exit(1);
});

var myKettle = new iKettle(host);

// Watchdog: detect silent hangs where the kettle stops sending status packets
var staleCheckInterval = setInterval(function() {
  var silentMs = Date.now() - lastStatusAt;
  if (silentMs > STALE_TIMEOUT_MS) {
    logError("No statusMessage from kettle for " + Math.round(silentMs / 1000) + "s. Exiting for Supervisor restart.");
    clearInterval(staleCheckInterval);
    client.publish(availabilityTopic, "offline", { retain: true, qos: 1 });
    process.exit(1);
  }
}, 30000);

log("Connecting to kettle " + host);
myKettle.connect().then(function() {
  log("Connected to kettle " + host);
  lastStatusAt = Date.now();
  if (myKettle.smarterClient && myKettle.smarterClient.socket) {
    myKettle.smarterClient.socket.setKeepAlive(true, 15000);
    log("Enabled TCP keep-alive (15s) on kettle socket");
  }
}).catch(function(err) {
  logError("Failed to connect to kettle " + host + ":", err);
  process.exit(1);
});

myKettle.on("error", function(err) {
  logError("Kettle error, exiting:", err);
  client.publish(availabilityTopic, "offline", { retain: true, qos: 1 });
  process.exit(1);
});

myKettle.on("close", function() {
  logError("Kettle connection closed, exiting.");
  client.publish(availabilityTopic, "offline", { retain: true, qos: 1 });
  process.exit(1);
});

myKettle.on("statusMessage", function(status) {
  lastStatusAt = Date.now();
  hasStatus = true;

  // Reset retry counter once valid data is flowing again
  if (myKettle.smarterClient && myKettle.smarterClient.connectionRetries > 0) {
    myKettle.smarterClient.connectionRetries = 0;
    log("Reset connectionRetries to 0");
    if (myKettle.smarterClient.socket) {
      myKettle.smarterClient.socket.setKeepAlive(true, 15000);
      log("Re-enabled TCP keep-alive (15s) on reconnected socket");
    }
  }

  var rawLevel = Number(status.waterlevelLiters || 0);
  var adjustedLevel = Math.max(0, Number((rawLevel + waterLevelOffset).toFixed(3)));
  currentWaterLevel = adjustedLevel;
  isOnBase = Boolean(status.onBase);

  recentLevels.push(adjustedLevel);
  if (recentLevels.length > MAX_SAMPLES) {
    recentLevels.shift();
  }
  var filteredLevel = Number((recentLevels.reduce(function(a, b) { return a + b; }, 0) / recentLevels.length).toFixed(2));
  var mugs = Math.floor(Math.max(0, filteredLevel) / mugSizeLiters);

  log("Status: " + JSON.stringify(status) + " (adjustedLevel=" + adjustedLevel + "L, filteredLevel=" + filteredLevel + "L, mugs=" + mugs + ")");

  if (client.connected) {
    if (!status.heating) heatingTo = 0;
    client.publish(`${baseTopic}/heating`, status.heating ? "on" : "off");
    client.publish(`${baseTopic}/heatingTo`, `${heatingTo}`);
    client.publish(`${baseTopic}/status`, JSON.stringify(status));
    client.publish(`${baseTopic}/temperature`, `${status.temperature}`);
    client.publish(`${baseTopic}/onBase`, isOnBase ? "true" : "false");
    client.publish(`${baseTopic}/isConnected`, "true");
    client.publish(`${baseTopic}/waterlevelLiters`, `${adjustedLevel}`);
    client.publish(`${baseTopic}/waterlevelFiltered`, `${filteredLevel}`);
    client.publish(`${baseTopic}/waterlevelMugs`, `${mugs}`);
  }
});

// Handle incoming MQTT commands and slider updates
client.on('message', function(topic, message) {
  log("Message received on " + topic + ": " + message);

  if (topic === `${baseTopic}/targetTemp/set`) {
    var newTemp = parseInt(String(message), 10);
    if (!isNaN(newTemp)) {
      targetTemp = Math.min(100, Math.max(50, newTemp));
      client.publish(`${baseTopic}/targetTemp`, `${targetTemp}`, { retain: true, qos: 1 });
      log("Updated targetTemp to " + targetTemp + "°C");
    }
    return;
  }

  if (topic === `${baseTopic}/keepWarm/set`) {
    var newKeepWarm = parseInt(String(message), 10);
    if (!isNaN(newKeepWarm)) {
      keepWarmMinutes = Math.min(40, Math.max(0, newKeepWarm));
      client.publish(`${baseTopic}/keepWarm`, `${keepWarmMinutes}`, { retain: true, qos: 1 });
      log("Updated keepWarmMinutes to " + keepWarmMinutes + " min");
    }
    return;
  }

  if (topic !== commandTopic) return;

  var commands = String(message).split(":");
  var command = commands[0];
  var temperature = parseInt(commands[1] || 100, 10);
  var keepWarmTime = parseInt(commands[2] || 0, 10);

  log("Command: " + command);

  switch (String(command)) {
    case 'startHeating':
    case 'startHeatingCustom':
      if (hasStatus && !isOnBase) {
        logError("Blocked boil command: kettle is not on the base.");
        client.publish(`${baseTopic}/error`, "not_on_base");
        return;
      }
      if (hasStatus && currentWaterLevel < minWaterLevelLiters) {
        logError("Blocked boil command: water level (" + currentWaterLevel + "L) is below minimum (" + minWaterLevelLiters + "L).");
        client.publish(`${baseTopic}/error`, "low_water");
        return;
      }
      if (command === 'startHeatingCustom') {
        heatingTo = temperature;
        return myKettle.startHeatingCustom(temperature, keepWarmTime);
      }
      if (targetTemp < 100 || keepWarmMinutes > 0) {
        heatingTo = targetTemp;
        return myKettle.startHeatingCustom(targetTemp, keepWarmMinutes);
      }
      return myKettle.startHeating();

    case 'stopHeating':
      return myKettle.stopHeating();

    case 'status':
      return myKettle.getInfo();

    default:
      logError("Unknown command: " + command);
      return;
  }
});
var Promise = require('bluebird');
var iKettle = require('smarter-devices-promise').iKettle;
var fs = require('fs');

function log(msg) {
  console.log("[" + new Date().toISOString() + "] " + msg);
}

function logError(msg, err) {
  console.error("[" + new Date().toISOString() + "] " + msg, err || "");
}

// Exit cleanly on unhandled errors so Home Assistant Supervisor Watchdog restarts the add-on
process.on('uncaughtException', function(err) {
  logError("Uncaught exception, exiting:", err);
  process.exit(1);
});

process.on('unhandledRejection', function(reason) {
  logError("Unhandled promise rejection, exiting:", reason);
  process.exit(1);
});

var hassio_options = {};

if (fs.existsSync('/data/options.json')) {
  hassio_options = JSON.parse(fs.readFileSync('/data/options.json', 'utf8'));
  log("Loaded hassio config...");
} else if (fs.existsSync('./dev_options.json')) {
  hassio_options = JSON.parse(fs.readFileSync('./dev_options.json', 'utf8'));
  log("Loaded development config...");
} else {
  logError("No config found! Please configure in hassio or provide dev_options.json.");
  process.exit(1);
}

var discoveryPrefix = hassio_options.discoveryPrefix || "homeassistant";
var mqttServer = hassio_options.mqttHost || "localhost";
var host = hassio_options.kettleIP;
var kettleName = hassio_options.kettleName;
var uniqueKettleID = hassio_options.kettleUniqueID;
var waterLevelOffset = Number(hassio_options.waterLevelOffset || 0);
var minWaterLevelLiters = Number(hassio_options.minWaterLevelLiters || 0.3);
var mugSizeLiters = Number(hassio_options.mugSizeLiters || 0.25);
var recentLevels = [];
var MAX_SAMPLES = 5;


// Support both comma-separated string ("70,80,90,100"), single number (90), or array ([70, 80, 90, 100])
var rawTemps = hassio_options.additionalTemperatures;
var additionalTemperatures = Array.isArray(rawTemps)
  ? rawTemps
  : (rawTemps !== undefined && rawTemps !== null && rawTemps !== ""
      ? String(rawTemps).split(",").map(function(t) { return parseInt(t.trim(), 10); }).filter(function(n) { return !isNaN(n); })
      : []);

log("Using waterLevelOffset: " + waterLevelOffset + ", minWaterLevelLiters: " + minWaterLevelLiters);

// Check if enough data to actually start up
if (!host || host === "your_ip_here" || !kettleName || !uniqueKettleID || !mqttServer) {
  logError("Not enough configuration to start, please check configuration.");
  process.exit(1);
}

var baseTopic = `iKettle/${uniqueKettleID}`;
var availabilityTopic = `${baseTopic}/availability`;
var commandTopic = `${baseTopic}/command`;

var heatingTo = 0;
var targetTemp = 100;
var keepWarmMinutes = 0;
var currentWaterLevel = 0;
var isOnBase = false;
var hasStatus = false;
var lastStatusAt = Date.now();
var STALE_TIMEOUT_MS = 3 * 60 * 1000; // Exit if no statusMessage for 3 minutes

var deviceInfo = {
  "identifiers": [uniqueKettleID],
  "name": kettleName,
  "manufacturer": "Smarter",
  "model": "iKettle 2.0"
};

var mqttOptions = {
  clientId: `iKettle2mqtt_${uniqueKettleID}`,
  clean: true,
  will: {
    topic: availabilityTopic,
    payload: "offline",
    qos: 1,
    retain: true
  }
};

if (hassio_options.mqttUser) {
  mqttOptions.username = hassio_options.mqttUser;
  mqttOptions.password = hassio_options.mqttPassword;
}

var client = mqtt.connect("mqtt://" + mqttServer, mqttOptions);

function publishDiscovery() {
  if (hassio_options.discoveryEnabled != true) return;

  var messageOptions = { retain: true, qos: 1 };

  // Main boil switch
  var config = {
    "name": "Boil",
    "unique_id": uniqueKettleID,
    "payload_off": "stopHeating",
    "payload_on": "startHeating",
    "state_off": "off",
    "state_on": "on",
    "command_topic": commandTopic,
    "state_topic": `${baseTopic}/heating`,
    "availability_topic": availabilityTopic,
    "icon": "mdi:kettle",
    "device": deviceInfo
  };
  client.publish(`${discoveryPrefix}/switch/iKettle_${uniqueKettleID}/config`, JSON.stringify(config), messageOptions);

  // Additional temperature preset switches
  additionalTemperatures.forEach(function(element) {
    var tempConfig = {
      "name": `${element}°C`,
      "unique_id": `${uniqueKettleID}_${element}`,
      "payload_off": "stopHeating",
      "payload_on": `startHeatingCustom:${element}`,
      "state_off": "0",
      "state_on": `${element}`,
      "command_topic": commandTopic,
      "state_topic": `${baseTopic}/heatingTo`,
      "availability_topic": availabilityTopic,
      "icon": "mdi:kettle",
      "device": deviceInfo
    };
    client.publish(`${discoveryPrefix}/switch/iKettle_${uniqueKettleID}_${element}/config`, JSON.stringify(tempConfig), messageOptions);
  });

  // Temperature sensor
  var tempSensorConfig = {
    "name": "Temperature",
    "unique_id": `${uniqueKettleID}_temperature`,
    "state_topic": `${baseTopic}/temperature`,
    "availability_topic": availabilityTopic,
    "unit_of_measurement": "°C",
    "device_class": "temperature",
    "state_class": "measurement",
    "device": deviceInfo
  };
  client.publish(`${discoveryPrefix}/sensor/iKettle_${uniqueKettleID}_temperature/config`, JSON.stringify(tempSensorConfig), messageOptions);

  // On base binary sensor
  var baseSensorConfig = {
    "name": "On Base",
    "unique_id": `${uniqueKettleID}_base`,
    "state_topic": `${baseTopic}/onBase`,
    "availability_topic": availabilityTopic,
    "payload_off": "false",
    "payload_on": var mqtt = require('mqtt');
var Promise = require('bluebird');
var iKettle = require('smarter-devices-promise').iKettle;
var fs = require('fs');

function log(msg) {
  console.log("[" + new Date().toISOString() + "] " + msg);
}

function logError(msg, err) {
  console.error("[" + new Date().toISOString() + "] " + msg, err || "");
}

// Exit cleanly on unhandled errors so Home Assistant Supervisor Watchdog restarts the add-on
process.on('uncaughtException', function(err) {
  logError("Uncaught exception, exiting:", err);
  process.exit(1);
});

process.on('unhandledRejection', function(reason) {
  logError("Unhandled promise rejection, exiting:", reason);
  process.exit(1);
});

var hassio_options = {};

if (fs.existsSync('/data/options.json')) {
  hassio_options = JSON.parse(fs.readFileSync('/data/options.json', 'utf8'));
  log("Loaded hassio config...");
} else if (fs.existsSync('./dev_options.json')) {
  hassio_options = JSON.parse(fs.readFileSync('./dev_options.json', 'utf8'));
  log("Loaded development config...");
} else {
  logError("No config found! Please configure in hassio or provide dev_options.json.");
  process.exit(1);
}

var discoveryPrefix = hassio_options.discoveryPrefix || "homeassistant";
var mqttServer = hassio_options.mqttHost || "localhost";
var host = hassio_options.kettleIP;
var kettleName = hassio_options.kettleName;
var uniqueKettleID = hassio_options.kettleUniqueID;
var waterLevelOffset = Number(hassio_options.waterLevelOffset || 0);
var minWaterLevelLiters = Number(hassio_options.minWaterLevelLiters || 0.3);
var mugSizeLiters = Number(hassio_options.mugSizeLiters || 0.25);
var recentLevels = [];
var MAX_SAMPLES = 5;

// Support both comma-separated string ("70,80,90,100"), single number (90), or array ([70, 80, 90, 100])
var rawTemps = hassio_options.additionalTemperatures;
var additionalTemperatures = Array.isArray(rawTemps)
  ? rawTemps
  : (rawTemps !== undefined && rawTemps !== null && rawTemps !== ""
      ? String(rawTemps).split(",").map(function(t) { return parseInt(t.trim(), 10); }).filter(function(n) { return !isNaN(n); })
      : []);

log("Using waterLevelOffset: " + waterLevelOffset + ", minWaterLevelLiters: " + minWaterLevelLiters + ", mugSizeLiters: " + mugSizeLiters);

// Check if enough data to actually start up
if (!host || host === "your_ip_here" || !kettleName || !uniqueKettleID || !mqttServer) {
  logError("Not enough configuration to start, please check configuration.");
  process.exit(1);
}

var baseTopic = `iKettle/${uniqueKettleID}`; var availabilityTopic = `${baseTopic}/availability`;
var commandTopic = `${baseTopic}/command`;  var heatingTo = 0; var targetTemp = 100; var keepWarmMinutes = 0; var currentWaterLevel = 0; var isOnBase = false; var hasStatus = false; var lastStatusAt = Date.now(); var STALE_TIMEOUT_MS = 3 * 60 * 1000; // Exit if no statusMessage for 3 minutes  var deviceInfo = { "identifiers": [uniqueKettleID], "name": kettleName, "manufacturer": "Smarter", "model": "iKettle 2.0" };  var mqttOptions = { clientId: `iKettle2mqtt_${uniqueKettleID}`,
  clean: true,
  will: {
    topic: availabilityTopic,
    payload: "offline",
    qos: 1,
    retain: true
  }
};

if (hassio_options.mqttUser) {
  mqttOptions.username = hassio_options.mqttUser;
  mqttOptions.password = hassio_options.mqttPassword;
}

var client = mqtt.connect("mqtt://" + mqttServer, mqttOptions);

function publishDiscovery() {
  if (hassio_options.discoveryEnabled != true) return;

  var messageOptions = { retain: true, qos: 1 };

  // Main boil switch
  var config = {
    "name": "Boil",
    "unique_id": uniqueKettleID,
    "payload_off": "stopHeating",
    "payload_on": "startHeating",
    "state_off": "off",
    "state_on": "on",
    "command_topic": commandTopic,
    "state_topic": `${baseTopic}/heating`, "availability_topic": availabilityTopic, "icon": "mdi:kettle", "device": deviceInfo }; client.publish(`${discoveryPrefix}/switch/iKettle_${uniqueKettleID}/config`, JSON.stringify(config), messageOptions);  // Additional temperature preset switches additionalTemperatures.forEach(function(element) { var tempConfig = { "name": `${element"true",
    "device": deviceInfo
  };
  client.publish(`${discoveryPrefix}/binary_sensor/iKettle_${uniqueKettleID}_base/config`, JSON.stringify(baseSensorConfig), messageOptions);

  // Water level sensor
  var levelSensorConfig = {
    "name": "Water Level",
    "unique_id": `${uniqueKettleID}_waterlevelLiters`,
    "state_topic": `${baseTopic}/waterlevelLiters`,
    "availability_topic": availabilityTopic,
    "unit_of_measurement": "L",
    "device_class": "water",
    "state_class": "measurement",
    "device": deviceInfo
  };
  client.publish(`${discoveryPrefix}/sensor/iKettle_${uniqueKettleID}/config`, JSON.stringify(levelSensorConfig), messageOptions);

  // Connected binary sensor
  var isConnectedConfig = {
    "name": "Connected",
    "unique_id": `${uniqueKettleID}_connected`,
    "state_topic": `${baseTopic}/isConnected`,
    "availability_topic": availabilityTopic,
    "payload_off": "false",
    "payload_on": "true",
    "device_class": "connectivity",
    "device": deviceInfo
  };
  client.publish(`${discoveryPrefix}/binary_sensor/iKettle_${uniqueKettleID}_connected/config`, JSON.stringify(isConnectedConfig), messageOptions);

  // Target temperature slider (50–100°C)
  var targetTempConfig = {
    "name": "Target Temperature",
    "unique_id": `${uniqueKettleID}_target_temp`,
    "command_topic": `${baseTopic}/targetTemp/set`,
    "state_topic": `${baseTopic}/targetTemp`,
    "availability_topic": availabilityTopic,
    "min": 50,
    "max": 100,
    "step": 5,
    "unit_of_measurement": "°C",
    "mode": "slider",
    "icon": "mdi:thermometer",
    "device": deviceInfo
  };
  client.publish(`${discoveryPrefix}/number/iKettle_${uniqueKettleID}_target_temp/config`, JSON.stringify(targetTempConfig), messageOptions);

  // Keep warm duration slider (0–40 min)
  var keepWarmConfig = {
    "name": "Keep Warm",
    "unique_id": `${uniqueKettleID}_keep_warm`,
    "command_topic": `${baseTopic}/keepWarm/set`,
    "state_topic": `${baseTopic}/keepWarm`,
    "availability_topic": availabilityTopic,
    "min": 0,
    "max": 40,
    "step": 5,
    "unit_of_measurement": "min",
    "mode": "slider",
    "icon": "mdi:timer-outline",
    "device": deviceInfo
  };
  client.publish(`${discoveryPrefix}/number/iKettle_${uniqueKettleID}_keep_warm/config`, JSON.stringify(keepWarmConfig), messageOptions);

  log("Published Home Assistant auto-discovery configs.");
}

client.on("connect", function() {
  log("MQTT connected");
  client.publish(availabilityTopic, "online", { retain: true, qos: 1 });
  client.subscribe(commandTopic, { qos: 1 });
  client.subscribe(`${baseTopic}/targetTemp/set`, { qos: 1 });
  client.subscribe(`${baseTopic}/keepWarm/set`, { qos: 1 });
  client.publish(`${baseTopic}/targetTemp`, `${targetTemp}`, { retain: true, qos: 1 });
  client.publish(`${baseTopic}/keepWarm`, `${keepWarmMinutes}`, { retain: true, qos: 1 });
  publishDiscovery();
});

client.on("error", function(error) {
  logError("MQTT error, exiting:", error);
  process.exit(1);
});

var myKettle = new iKettle(host);

// Watchdog: detect silent hangs where the kettle stops sending status packets
var staleCheckInterval = setInterval(function() {
  var silentMs = Date.now() - lastStatusAt;
  if (silentMs > STALE_TIMEOUT_MS) {
    logError("No statusMessage from kettle for " + Math.round(silentMs / 1000) + "s. Exiting for Supervisor restart.");
    clearInterval(staleCheckInterval);
    client.publish(availabilityTopic, "offline", { retain: true, qos: 1 });
    process.exit(1);
  }
}, 30000);

log("Connecting to kettle " + host);
myKettle.connect().then(function() {
  log("Connected to kettle " + host);
  lastStatusAt = Date.now();
  if (myKettle.smarterClient && myKettle.smarterClient.socket) {
    myKettle.smarterClient.socket.setKeepAlive(true, 15000);
    log("Enabled TCP keep-alive (15s) on kettle socket");
  }
 
}).catch(function(err) {
  logError("Failed to connect to kettle " + host + ":", err);
  process.exit(1);
});

myKettle.on("error", function(err) {
  logError("Kettle error, exiting:", err);
  client.publish(availabilityTopic, "offline", { retain: true, qos: 1 });
  process.exit(1);
});

myKettle.on("close", function() {
  logError("Kettle connection closed, exiting.");
  client.publish(availabilityTopic, "offline", { retain: true, qos: 1 });
  process.exit(1);
});

myKettle.on("statusMessage", function(status) {
  lastStatusAt = Date.now();
  hasStatus = true;

  // Reset retry counter once valid data is flowing again
  if (myKettle.smarterClient && myKettle.smarterClient.connectionRetries > 0) {
    myKettle.smarterClient.connectionRetries = 0;
    log("Reset connectionRetries to 0");
    if (myKettle.smarterClient.socket) {
      myKettle.smarterClient.socket.setKeepAlive(true, 15000);
      log("Re-enabled TCP keep-alive (15s) on reconnected socket");
    }
  }

  var rawLevel = Number(status.waterlevelLiters || 0);
  var adjustedLevel = Math.max(0, Number((rawLevel + waterLevelOffset).toFixed(3)));
  currentWaterLevel = adjustedLevel;
  isOnBase = Boolean(status.onBase);

  log("Status: " + JSON.stringify(status) + " (adjustedLevel=" + adjustedLevel + "L)");

  if (client.connected) {
    if (!status.heating) heatingTo = 0;
    client.publish(`${baseTopic}/heating`, status.heating ? "on" : "off");
    client.publish(`${baseTopic}/heatingTo`, `${heatingTo}`);
    client.publish(`${baseTopic}/status`, JSON.stringify(status));
    client.publish(`${baseTopic}/temperature`, `${status.temperature}`);
    client.publish(`${baseTopic}/onBase`, isOnBase ? "true" : "false");
    client.publish(`${baseTopic}/isConnected`, "true");
    client.publish(`${baseTopic}/waterlevelLiters`, `${adjustedLevel}`);
  }
});

// Handle incoming MQTT commands and slider updates
client.on('message', function(topic, message) {
  log("Message received on " + topic + ": " + message);

  if (topic === `${baseTopic}/targetTemp/set`) {
    var newTemp = parseInt(String(message), 10);
    if (!isNaN(newTemp)) {
      targetTemp = Math.min(100, Math.max(50, newTemp));
      client.publish(`${baseTopic}/targetTemp`, `${targetTemp}`, { retain: true, qos: 1 });
      log("Updated targetTemp to " + targetTemp + "°C");
    }
    return;
  }

  if (topic === `${baseTopic}/keepWarm/set`) {
    var newKeepWarm = parseInt(String(message), 10);
    if (!isNaN(newKeepWarm)) {
      keepWarmMinutes = Math.min(40, Math.max(0, newKeepWarm));
      client.publish(`${baseTopic}/keepWarm`, `${keepWarmMinutes}`, { retain: true, qos: 1 });
      log("Updated keepWarmMinutes to " + keepWarmMinutes + " min");
    }
    return;
  }

  if (topic !== commandTopic) return;

  var commands = String(message).split(":");
  var command = commands[0];
  var temperature = parseInt(commands[1] || 100, 10);
  var keepWarmTime = parseInt(commands[2] || 0, 10);

  log("Command: " + command);

  switch (String(command)) {
    case 'startHeating':
    case 'startHeatingCustom':
      if (hasStatus && !isOnBase) {
        logError("Blocked boil command: kettle is not on the base.");
        client.publish(`${baseTopic}/error`, "not_on_base");
        return;
      }
      if (hasStatus && currentWaterLevel < minWaterLevelLiters) {
        logError("Blocked boil command: water level (" + currentWaterLevel + "L) is below minimum (" + minWaterLevelLiters + "L).");
        client.publish(`${baseTopic}/error`, "low_water");
        return;
      }
      if (command === 'startHeatingCustom') {
        heatingTo = temperature;
        return myKettle.startHeatingCustom(temperature, keepWarmTime);
      }
      if (targetTemp < 100 || keepWarmMinutes > 0) {
        heatingTo = targetTemp;
        return myKettle.startHeatingCustom(targetTemp, keepWarmMinutes);
      }
      return myKettle.startHeating();

    case 'stopHeating':
      return myKettle.stopHeating();

    case 'status':
      return myKettle.getInfo();

    default:
      logError("Unknown command: " + command);
      return;
  }
});
