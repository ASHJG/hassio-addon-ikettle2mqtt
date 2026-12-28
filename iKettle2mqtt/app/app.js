var mqtt = require('mqtt');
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

  // Connected binary sensor (fixed state_topic & payload)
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

  log("Published Home Assistant auto-discovery configs.");
}

client.on("connect", function() {
  log("MQTT connected");
  client.publish(availabilityTopic, "online", { retain: true, qos: 1 });
  client.subscribe(commandTopic, { qos: 1 });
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

// Handle incoming MQTT commands
client.on('message', function(topic, message) {
  log("Message received on " + topic + ": " + message);
  if (topic !== commandTopic) return;

  var commands = String(message).split(":");
  var command = commands[0];
  var temperature = parseInt(commands[1] || 100);
  var keepWarmTime = parseInt(commands[2] || 0);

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
