const haversine = (a,b) => {
  const R=6371, rad=x=>x*Math.PI/180;
  const dLat=rad(b.lat-a.lat), dLng=rad(b.lng-a.lng);
  const x=Math.sin(dLat/2)**2+Math.cos(rad(a.lat))*Math.cos(rad(b.lat))*Math.sin(dLng/2)**2;
  return 2*R*Math.asin(Math.sqrt(x));
};
const routeLength = route => route.slice(1).reduce((sum,p,i)=>sum+haversine(route[i],p),0);
const twoOpt = route => {
  let best=[...route], improved=true;
  while(improved){ improved=false;
    for(let i=1;i<best.length-2;i++) for(let k=i+1;k<best.length-1;k++){
      const candidate=[...best.slice(0,i),...best.slice(i,k+1).reverse(),...best.slice(k+1)];
      if(routeLength(candidate)+1e-5<routeLength(best)){best=candidate;improved=true;}
    }
  }
  return best;
};
export function optimizeRoute(start, stops){
  const unvisited=[...stops], route=[start]; let current=start;
  while(unvisited.length){
    unvisited.sort((a,b)=>haversine(current,a.position)-haversine(current,b.position));
    const next=unvisited.shift(); route.push(next.position); current=next.position;
  }
  const optimized=twoOpt(route);
  const distance=routeLength(optimized);
  return {route:optimized,distanceKm:Number(distance.toFixed(2)),estimatedMinutes:Math.round(distance/25*60+stops.length*4),stopOrder:optimized.slice(1).map(p=>stops.find(s=>s.position===p)?.id).filter(Boolean)};
}
export { haversine };
