const center = [28.6139, 77.2090];
const point = (latOffset, lngOffset) => ({ lat: center[0] + latOffset, lng: center[1] + lngOffset });

export const vehicles = [
  { id:'VH-01', driver:'Aarav Mehta', status:'moving', capacity:12, load:8, speed:34, position:point(.015,.012), route:[point(.015,.012),point(.021,.017),point(.028,.009),point(.034,.020)], routeIndex:0, battery:84, deliveries:['PK-101','PK-102','PK-103'], incident:null },
  { id:'VH-02', driver:'Isha Kapoor', status:'moving', capacity:10, load:5, speed:28, position:point(-.013,.019), route:[point(-.013,.019),point(-.020,.025),point(-.024,.014),point(-.031,.022)], routeIndex:0, battery:67, deliveries:['PK-104','PK-105'], incident:null },
  { id:'VH-03', driver:'Kabir Singh', status:'idle', capacity:14, load:0, speed:0, position:point(.004,-.021), route:[point(.004,-.021)], routeIndex:0, battery:92, deliveries:[], incident:null },
  { id:'VH-04', driver:'Ananya Rao', status:'delayed', capacity:12, load:10, speed:12, position:point(-.026,-.013), route:[point(-.026,-.013),point(-.018,-.019),point(-.009,-.011),point(.002,-.016)], routeIndex:0, battery:52, deliveries:['PK-106','PK-107','PK-108'], incident:null },
  { id:'VH-05', driver:'Rohan Das', status:'moving', capacity:8, load:4, speed:31, position:point(.028,-.028), route:[point(.028,-.028),point(.020,-.021),point(.013,-.032),point(.006,-.024)], routeIndex:0, battery:76, deliveries:['PK-109','PK-110'], incident:null },
  { id:'VH-06', driver:'Meera Shah', status:'idle', capacity:10, load:0, speed:0, position:point(-.035,.005), route:[point(-.035,.005)], routeIndex:0, battery:88, deliveries:[], incident:null }
];
export const deliveries = [
  { id:'PK-101', customer:'Neha Verma', address:'Sector 4 · Demo City', position:point(.028,.009), priority:'high', status:'in-transit', vehicleId:'VH-01', window:'10:30–11:00', etaMinutes:18 },
  { id:'PK-102', customer:'Arjun Patel', address:'Sector 8 · Demo City', position:point(.034,.020), priority:'normal', status:'in-transit', vehicleId:'VH-01', window:'11:00–12:00', etaMinutes:27 },
  { id:'PK-103', customer:'Sara Khan', address:'Sector 11 · Demo City', position:point(.021,.017), priority:'normal', status:'in-transit', vehicleId:'VH-01', window:'11:00–12:00', etaMinutes:15 },
  { id:'PK-104', customer:'Dev Malhotra', address:'Sector 2 · Demo City', position:point(-.024,.014), priority:'urgent', status:'in-transit', vehicleId:'VH-02', window:'10:15–10:45', etaMinutes:22 },
  { id:'PK-105', customer:'Priya Joshi', address:'Sector 6 · Demo City', position:point(-.031,.022), priority:'normal', status:'in-transit', vehicleId:'VH-02', window:'11:30–12:00', etaMinutes:30 },
  { id:'PK-106', customer:'Vikram Sethi', address:'Sector 9 · Demo City', position:point(-.009,-.011), priority:'high', status:'in-transit', vehicleId:'VH-04', window:'10:30–11:00', etaMinutes:45 },
  { id:'PK-107', customer:'Tara Nair', address:'Sector 12 · Demo City', position:point(.002,-.016), priority:'normal', status:'in-transit', vehicleId:'VH-04', window:'11:00–12:00', etaMinutes:51 },
  { id:'PK-108', customer:'Aditi Roy', address:'Sector 3 · Demo City', position:point(-.018,-.019), priority:'urgent', status:'in-transit', vehicleId:'VH-04', window:'10:15–10:45', etaMinutes:39 },
  { id:'PK-109', customer:'Karan Gupta', address:'Sector 5 · Demo City', position:point(.013,-.032), priority:'normal', status:'in-transit', vehicleId:'VH-05', window:'11:30–12:00', etaMinutes:26 },
  { id:'PK-110', customer:'Maya Iyer', address:'Sector 10 · Demo City', position:point(.006,-.024), priority:'high', status:'in-transit', vehicleId:'VH-05', window:'10:45–11:15', etaMinutes:20 }
];
export const events = [
  { id:1, type:'info', title:'Fleet simulation initialized', detail:'Synthetic vehicle stream is active', time:new Date().toISOString() },
  { id:2, type:'success', title:'VH-01 departed hub', detail:'8 parcels assigned to route', time:new Date().toISOString() },
  { id:3, type:'warning', title:'VH-04 running behind schedule', detail:'Traffic slowdown detected in simulated zone', time:new Date().toISOString() }
];
export const incidents = [];
