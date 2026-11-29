import 'dotenv/config';
import express from 'express';
import cors from 'cors';
import http from 'node:http';
import { Server } from 'socket.io';
import { Kafka, logLevel } from 'kafkajs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

// RoutePulse's new hackathon backend: synthetic GPS source + Condense Kafka edge.
// All business processing (speed classification / geofence / alert routing) belongs in Condense.
const app = express();
const server = http.createServer(app);
const allowedOrigin = process.env.FRONTEND_ORIGIN;
const io = new Server(server, allowedOrigin ? { cors: { origin: allowedOrigin } } : {});
if (allowedOrigin) app.use(cors({ origin: allowedOrigin }));
app.use(express.json());

const prefix = process.env.TEAM_PREFIX;
const rawTopic = process.env.KAFKA_TOPIC_RAW || (prefix ? `${prefix}.gps-raw` : '');
const outputTopic = process.env.KAFKA_TOPIC_PROCESSED || (prefix ? `${prefix}.gps-processed` : '');
const brokers = (process.env.KAFKA_BROKERS || '').split(',').map(s => s.trim()).filter(Boolean);
const kafkaReady = Boolean(brokers.length && process.env.KAFKA_USERNAME && process.env.KAFKA_PASSWORD && rawTopic && outputTopic);
let producer, consumer, kafkaConnected = false, lastKafkaError = null;

const origin = { lat: 28.6139, lng: 77.2090 };
const point = (a,b) => ({ lat: origin.lat+a, lng: origin.lng+b });
const vehicles = [
 {id:'VH-01',driver:'Aarav Mehta',status:'moving',capacity:12,load:8,speed:32,position:point(.010,.008),battery:84,deliveries:['PK-101','PK-102'],route:[],routeIndex:0},
 {id:'VH-02',driver:'Isha Kapoor',status:'moving',capacity:10,load:5,speed:27,position:point(-.012,.014),battery:67,deliveries:['PK-103'],route:[],routeIndex:0},
 {id:'VH-03',driver:'Kabir Singh',status:'idle',capacity:14,load:0,speed:0,position:point(.004,-.018),battery:92,deliveries:[],route:[],routeIndex:0},
 {id:'VH-04',driver:'Ananya Rao',status:'delayed',capacity:12,load:7,speed:18,position:point(-.020,-.010),battery:52,deliveries:['PK-104','PK-105'],route:[],routeIndex:0},
 {id:'VH-05',driver:'Rohan Das',status:'moving',capacity:8,load:4,speed:35,position:point(.022,-.020),battery:76,deliveries:['PK-106'],route:[],routeIndex:0}
];
const deliveries = [
 {id:'PK-101',customer:'Neha Verma',address:'Sector 4 · Demo City',position:point(.026,.010),priority:'high',status:'in-transit',vehicleId:'VH-01',window:'10:30–11:00',etaMinutes:18,risk:'low'},
 {id:'PK-102',customer:'Arjun Patel',address:'Sector 8 · Demo City',position:point(.030,.019),priority:'normal',status:'in-transit',vehicleId:'VH-01',window:'11:00–12:00',etaMinutes:27,risk:'medium'},
 {id:'PK-103',customer:'Sara Khan',address:'Sector 2 · Demo City',position:point(-.024,.012),priority:'urgent',status:'in-transit',vehicleId:'VH-02',window:'10:15–10:45',etaMinutes:22,risk:'medium'},
 {id:'PK-104',customer:'Vikram Sethi',address:'Sector 9 · Demo City',position:point(-.008,-.010),priority:'high',status:'in-transit',vehicleId:'VH-04',window:'10:30–11:00',etaMinutes:45,risk:'high'},
 {id:'PK-105',customer:'Tara Nair',address:'Sector 12 · Demo City',position:point(.002,-.016),priority:'normal',status:'in-transit',vehicleId:'VH-04',window:'11:00–12:00',etaMinutes:34,risk:'medium'},
 {id:'PK-106',customer:'Karan Gupta',address:'Sector 5 · Demo City',position:point(.013,-.032),priority:'normal',status:'in-transit',vehicleId:'VH-05',window:'11:30–12:00',etaMinutes:26,risk:'low'}
];
const events = [{id:'EVT-1',type:'info',title:'RoutePulse initialized',detail:'Synthetic GPS source ready; awaiting Condense processed stream',time:new Date().toISOString()}];
const incidents = [];
const now = () => new Date().toISOString();
function addEvent(type,title,detail){const e={id:`EVT-${Date.now()}-${Math.floor(Math.random()*999)}`,type,title,detail,time:now()};events.unshift(e);events.splice(0,50);io.emit('event:new',e);return e;}
function metrics(){const total=deliveries.length, delivered=deliveries.filter(d=>d.status==='delivered').length, active=deliveries.filter(d=>d.status!=='delivered');return {totalVehicles:vehicles.length,moving:vehicles.filter(v=>v.status==='moving').length,idle:vehicles.filter(v=>v.status==='idle').length,delivered,totalDeliveries:total,delayed:active.filter(d=>d.risk==='high').length,completionRate:total?Math.round(delivered/total*100):0,avgEta:Math.round(active.reduce((s,d)=>s+d.etaMinutes,0)/Math.max(1,active.length))};}
function snapshot(){return {vehicles,deliveries,events:events.slice(0,25),incidents,metrics:metrics(),stream:{provider:'Condense-managed Kafka',connected:kafkaConnected,rawTopic,processedTopic:outputTopic,lastError:lastKafkaError}};}

async function sendRawGps(vehicle){if(!producer||!kafkaConnected)return false;const event={eventId:`GPS-${vehicle.id}-${Date.now()}`,eventType:'vehicle.gps',vehicleId:vehicle.id,position:vehicle.position,speedKph:vehicle.speed,batteryPct:vehicle.battery,status:vehicle.status,recordedAt:now(),source:'routepulse-synthetic-generator'};try{await producer.send({topic:rawTopic,messages:[{key:vehicle.id,value:JSON.stringify(event)}]});return true;}catch(e){lastKafkaError=e.message;return false;}}
function applyCondenseOutput(record){const value=record?.value||record;if(!value||!value.vehicleId)return;const v=vehicles.find(x=>x.id===value.vehicleId);if(!v)return;if(value.position?.lat!=null&&value.position?.lng!=null)v.position=value.position;if(Number.isFinite(Number(value.speedKph)))v.speed=Number(value.speedKph);if(value.status)v.status=value.status;if(value.riskLevel)v.risk=value.riskLevel;if(value.alertType){const type=value.alertType==='overspeed'?'warning':'danger';addEvent(type,`${v.id}: ${value.alertType}`,value.message||'Condense generated a vehicle alert');}io.emit('dashboard:update',snapshot());}

async function connectKafka(){if(!kafkaReady){lastKafkaError='Missing Kafka settings. Fill TEAM_PREFIX, KAFKA_BROKERS, KAFKA_USERNAME and KAFKA_PASSWORD in backend/.env';console.warn(lastKafkaError);return;}
 const client=new Kafka({clientId:process.env.KAFKA_CLIENT_ID||'routepulse-api',brokers,ssl:(process.env.KAFKA_SSL||'true')==='true',sasl:{mechanism:process.env.KAFKA_SASL_MECHANISM||'plain',username:process.env.KAFKA_USERNAME,password:process.env.KAFKA_PASSWORD},logLevel:logLevel.ERROR});
 producer=client.producer({allowAutoTopicCreation:false});consumer=client.consumer({groupId:process.env.KAFKA_GROUP_ID||`${prefix}.routepulse-ui`});
 const pause=ms=>new Promise(r=>setTimeout(r,ms));let delay=1000;
 while(!kafkaConnected){try{await producer.connect();await consumer.connect();await consumer.subscribe({topic:outputTopic,fromBeginning:false});await consumer.run({eachMessage:async({message})=>{try{applyCondenseOutput(JSON.parse(message.value?.toString()||'{}'));}catch(e){lastKafkaError=`Bad processed JSON: ${e.message}`;}}});kafkaConnected=true;lastKafkaError=null;addEvent('success','Connected to Condense Kafka',`Publishing ${rawTopic}; consuming ${outputTopic}`);io.emit('dashboard:update',snapshot());}
 catch(e){lastKafkaError=e.message;console.error('[Kafka connect]',e.message);await Promise.allSettled([producer?.disconnect(),consumer?.disconnect()]);await pause(delay);delay=Math.min(delay*2,15000);}}
}

// In production, serve the built React app from this same Render web service.
const __dirname = path.dirname(fileURLToPath(import.meta.url));
const frontendDist = path.resolve(__dirname, '../../frontend/dist');
if (process.env.NODE_ENV === 'production') {
  app.use(express.static(frontendDist));
  app.get('*', (req, res, next) => {
    if (req.path.startsWith('/api/') || req.path.startsWith('/socket.io/')) return next();
    res.sendFile(path.join(frontendDist, 'index.html'));
  });
}

app.get('/api/health',(_,res)=>res.json({ok:true,service:'RoutePulse new backend',streamMode:'CONDENSE_KAFKA',kafka:snapshot().stream}));
app.get('/api/kafka/status',(_,res)=>res.json(snapshot().stream));
app.get('/api/dashboard',(_,res)=>res.json(snapshot()));
app.get('/api/vehicles',(_,res)=>res.json(vehicles));
app.get('/api/deliveries',(_,res)=>res.json(deliveries));
app.get('/api/events',(_,res)=>res.json(events.slice(0,40)));
app.get('/api/track/:id',(req,res)=>{const d=deliveries.find(x=>x.id.toLowerCase()===req.params.id.toLowerCase());return d?res.json(d):res.status(404).json({error:'Tracking ID not found'});});
app.post('/api/optimize',(_,res)=>{const assignments=[];for(const v of vehicles.filter(x=>x.status!=='incident')){const stops=deliveries.filter(d=>d.status!=='delivered'&&d.vehicleId===v.id);if(!stops.length)continue;const sorted=[...stops].sort((a,b)=>Math.hypot(a.position.lat-v.position.lat,a.position.lng-v.position.lng)-Math.hypot(b.position.lat-v.position.lat,b.position.lng-v.position.lng));const route=[v.position,...sorted.map(d=>d.position)];v.route=route;v.routeIndex=0;assignments.push({vehicleId:v.id,stopCount:stops.length,stopOrder:sorted.map(d=>d.id),route,distanceKm:Number((sorted.length*2.4).toFixed(1)),estimatedMinutes:sorted.length*8});}addEvent('info','Route plan prepared',`${assignments.length} vehicle routes prepared; GPS events continue through Condense`);io.emit('dashboard:update',snapshot());res.json({assignments,createdAt:now()});});
app.post('/api/incidents',(req,res)=>{const v=vehicles.find(x=>x.id===req.body.vehicleId);if(!v)return res.status(404).json({error:'Vehicle not found'});v.status='incident';v.speed=0;const affected=deliveries.filter(d=>d.vehicleId===v.id&&d.status!=='delivered');const incident={id:`INC-${Date.now()}`,vehicleId:v.id,type:req.body.type||'Simulated vehicle disruption',severity:'high',status:'open',createdAt:now(),affectedDeliveryIds:affected.map(d=>d.id)};incidents.unshift(incident);addEvent('danger',`${v.id} incident`,`${affected.length} deliveries affected`);io.emit('dashboard:update',snapshot());res.json({incident,affected,recovery:affected.map(d=>({deliveryId:d.id,fromVehicle:v.id,toVehicle:null,reason:'Operator review required'}))});});
app.post('/api/incidents/:id/recover',(req,res)=>{const inc=incidents.find(i=>i.id===req.params.id);if(!inc)return res.status(404).json({error:'Incident not found'});inc.status='recovery-planned';addEvent('success','Recovery review created','Incident marked for manual reassignment');io.emit('dashboard:update',snapshot());res.json({incident:inc,plan:inc.affectedDeliveryIds.map(deliveryId=>({deliveryId,fromVehicle:inc.vehicleId,toVehicle:null,reason:'Select an available vehicle in operations'}))});});
app.post('/api/simulation/delivery/:id/complete',(req,res)=>{const d=deliveries.find(x=>x.id===req.params.id);if(!d)return res.status(404).json({error:'Delivery not found'});d.status='delivered';d.etaMinutes=0;const v=vehicles.find(x=>x.id===d.vehicleId);if(v){v.load=Math.max(0,v.load-1);v.deliveries=v.deliveries.filter(x=>x!==d.id);}addEvent('success',`${d.id} delivered`,`${d.customer} · simulated delivery marked complete`);io.emit('dashboard:update',snapshot());res.json({delivery:d});});
io.on('connection',socket=>socket.emit('dashboard:update',snapshot()));

// Only synthetic coordinates are generated. The backend publishes raw GPS; Condense performs stream processing.
setInterval(()=>{for(const v of vehicles){if(v.status==='incident'||v.status==='idle')continue;v.position={lat:v.position.lat+(Math.random()-.48)*0.0007,lng:v.position.lng+(Math.random()-.48)*0.0007};v.speed=Math.max(0,Math.min(90,v.speed+(Math.random()-.5)*5));void sendRawGps(v);}io.emit('dashboard:update',snapshot());},Number(process.env.GPS_INTERVAL_MS||2500));
const PORT=Number(process.env.PORT||4000);server.listen(PORT,()=>{console.log(`RoutePulse API listening on ${PORT}`);void connectKafka();});
async function shutdown(){console.log('Stopping RoutePulse...');await Promise.allSettled([producer?.disconnect(),consumer?.disconnect()]);server.close(()=>process.exit(0));}
process.on('SIGINT',shutdown);process.on('SIGTERM',shutdown);
