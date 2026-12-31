# Databricks notebook source
# NetVision Live Data Generator
# Simulates the production feeds described in dataset.pdf:
#   1. Network telemetry (SNMP / ICMP synthetic probes / gNMI)  -> telemetry/
#   2. Application traffic flow analytics (NetFlow/IPFIX/DPI)   -> app_traffic/
#   3. Incident & alerting logs (ITSM / Alertmanager)          -> incidents/
# Emits one file per 10-min telemetry bucket / per hour, idempotent (skips
# existing files), so it can safely run every few minutes on a schedule.
# Timestamps are SGT wall-clock (UTC+8) school-day hours 07:00-18:00.

import os, json, random
from datetime import datetime, timedelta, timezone

random.seed()
VOL = "/Volumes/workspace/network_quality/telemetry_stream"
APPS = ['SLS', 'Microsoft Teams', 'Google Classroom', 'Zoom', 'YouTube EDU', 'Windows Update']

# School profiles: baseline / incident-peak / settle values (matches dashboard demo)
SCHOOLS = [
 dict(id='sch-01', zone='West',  lat=64.2, loss=3.42, jit=14.8, baseLat=20.0, baseLoss=0.05, baseJit=3.0, peakLat=78.0, peakLoss=3.9, start='08:18', dur=72, sev='Critical', status='Active', prim='SLS',
      apps={'SLS':320,'Microsoft Teams':190,'Google Classroom':110,'Zoom':80,'YouTube EDU':210,'Windows Update':640},
      rootCause='Unscheduled Windows Update delivery collided with morning SLS login surge (420+ students), saturating primary Singtel WAN uplink.',
      timeline=[('08:18:12','Packet loss crossed 1.0% threshold on WAN-PRI'),('08:26:40','Windows Update CDN traffic peaked at 640 Mbps'),('08:45:00','Auto-failover attempted; secondary link at 89% capacity'),('09:15:22','Elevated packet loss persists (3.42%); Zone IT ticket staged')]),
 dict(id='sch-02', zone='East',  lat=58.6, loss=1.85, jit=11.2, baseLat=15.0, baseLoss=0.02, baseJit=2.2, peakLat=64.0, peakLoss=2.1, start='08:24', dur=48, sev='Critical', status='Active', prim='Microsoft Teams',
      apps={'SLS':210,'Microsoft Teams':340,'Google Classroom':150,'Zoom':60,'YouTube EDU':410,'Windows Update':90},
      rootCause='Core distribution switch CPU spiked to 92% due to broadcast storm on Block C Wi-Fi VLAN alongside HD YouTube EDU streaming.',
      timeline=[('08:24:05','RTT spiked from 14 ms baseline to 58 ms'),('08:31:19','Block C AP-04 to AP-18 reporting high retry rates'),('08:50:10','Broadcast suppression engaged; latency stabilized near 56 ms')]),
 dict(id='sch-03', zone='North', lat=34.8, loss=0.42, jit=9.6, baseLat=16.0, baseLoss=0.03, baseJit=2.5, peakLat=41.0, peakLoss=0.55, start='09:05', dur=29, sev='Degraded', status='Investigating', prim='Zoom',
      apps={'SLS':180,'Microsoft Teams':120,'Google Classroom':160,'Zoom':390,'YouTube EDU':140,'Windows Update':70},
      rootCause='ISP routing blip at Woodlands regional POP causing asymmetric routing and voice/video jitter for Zoom classrooms.',
      timeline=[('09:05:33','Jitter exceeded 5.0 ms SLA threshold'),('09:12:00','BGP path shifted via secondary transit peer')]),
 dict(id='sch-04', zone='West',  lat=71.4, loss=2.95, jit=16.4, baseLat=14.0, baseLoss=0.02, baseJit=2.0, peakLat=82.0, peakLoss=4.1, start='10:12', dur=22, sev='Critical', status='Active', prim='Google Classroom',
      apps={'SLS':240,'Microsoft Teams':140,'Google Classroom':290,'Zoom':95,'YouTube EDU':160,'Windows Update':510},
      rootCause='Optical signal attenuation (-27.4 dBm) on primary fibre patch caused 3 link flaps, magnified by Windows Update sync traffic.',
      timeline=[('10:12:44','WAN interface down for 18 seconds (Flap #1)'),('10:19:02','Optical RX power warning raised (-27.4 dBm)'),('10:25:15','Traffic shifted to backup StarHub link')]),
 dict(id='sch-05', zone='South', lat=29.2, loss=0.35, jit=5.4, baseLat=13.0, baseLoss=0.02, baseJit=1.8, peakLat=33.0, peakLoss=0.40, start='11:04', dur=18, sev='Degraded', status='Acknowledged', prim='SLS',
      apps={'SLS':360,'Microsoft Teams':95,'Google Classroom':140,'Zoom':45,'YouTube EDU':110,'Windows Update':60},
      rootCause='High client density (>65 devices/AP) on Level 3 Hall wireless controller during P4 SLS digital assessment prep.',
      timeline=[('11:04:19','Deauthentication spike on WLC-BPPS-01'),('11:10:00','Band steering triggered to offload 2.4GHz clients')]),
 dict(id='sch-06', zone='North', lat=38.5, loss=0.28, jit=4.9, baseLat=12.0, baseLoss=0.01, baseJit=1.5, peakLat=41.0, peakLoss=0.31, start='14:16', dur=36, sev='Degraded', status='Active', prim='YouTube EDU',
      apps={'SLS':280,'Microsoft Teams':240,'Google Classroom':190,'Zoom':220,'YouTube EDU':680,'Windows Update':150},
      rootCause='Afternoon CCA & lecture livestreaming saturation on outbound proxy gateway.',
      timeline=[('14:16:08','Outbound throughput crossed 91% of link capacity'),('14:28:40','QoS policy throttled non-academic video streams')]),
 dict(id='sch-07', zone='East',  lat=27.4, loss=0.48, jit=6.1, baseLat=15.0, baseLoss=0.02, baseJit=1.9, peakLat=31.0, peakLoss=0.55, start='13:10', dur=24, sev='Degraded', status='Investigating', prim='Microsoft Teams',
      apps={'SLS':160,'Microsoft Teams':260,'Google Classroom':110,'Zoom':75,'YouTube EDU':130,'Windows Update':380},
      rootCause='Micro-burst drops on firewall egress queue during cloud backup & OS update synchronization.',
      timeline=[('13:10:55','Queue drops detected on FW-BVSS-01'),('13:18:22','Backup job paused to restore classroom bandwidth')]),
 dict(id='sch-08', zone='West',  lat=41.2, loss=0.55, jit=7.3, baseLat=17.0, baseLoss=0.03, baseJit=2.2, peakLat=46.0, peakLoss=0.62, start='08:32', dur=55, sev='Degraded', status='Active', prim='SLS',
      apps={'SLS':410,'Microsoft Teams':160,'Google Classroom':125,'Zoom':90,'YouTube EDU':185,'Windows Update':110},
      rootCause='Morning SLS surge compounded by DNS resolver latency spike on local caching server.',
      timeline=[('08:32:14','DNS lookup latency exceeded 180 ms'),('08:48:00','Failover to central MOE DNS cluster reduced RTT partially')]),
 dict(id='sch-09', zone='North', lat=11.4, loss=0.01, jit=0.9, apps={'SLS':210,'Microsoft Teams':85,'Google Classroom':95,'Zoom':30,'YouTube EDU':90,'Windows Update':45}),
 dict(id='sch-10', zone='South', lat=12.8, loss=0.02, jit=1.1, apps={'SLS':155,'Microsoft Teams':70,'Google Classroom':185,'Zoom':40,'YouTube EDU':80,'Windows Update':35}),
 dict(id='sch-11', zone='East',  lat=14.2, loss=0.01, jit=1.4, apps={'SLS':130,'Microsoft Teams':195,'Google Classroom':105,'Zoom':55,'YouTube EDU':110,'Windows Update':40}),
 dict(id='sch-12', zone='South', lat=13.1, loss=0.02, jit=1.0, apps={'SLS':140,'Microsoft Teams':90,'Google Classroom':85,'Zoom':170,'YouTube EDU':95,'Windows Update':30}),
]
HEATMAP = {
 'West':  {7:1,8:5,9:3,10:4,11:1,12:0,13:2,14:2,15:1,16:0,17:1,18:0},
 'East':  {7:0,8:4,9:2,10:1,11:1,12:0,13:3,14:2,15:1,16:0,17:0,18:0},
 'North': {7:0,8:2,9:3,10:1,11:0,12:0,13:1,14:3,15:2,16:1,17:0,18:0},
 'South': {7:0,8:1,9:0,10:1,11:2,12:1,13:0,14:1,15:0,16:0,17:0,18:0},
}
MINOR_CAUSES = ['Boot-up auth burst','Minor Wi-Fi roam drops','Post-recess classroom logins','CCA streaming spike','Minor jitter','Cloud backup sync','SLS load balancing','Minor DNS delay','Wi-Fi retry spike','Afternoon assessment traffic','Morning auth traffic','Minor latency bump','CCA video traffic','Minor packet drops','Minor AP roam','Controller rebalancing']
HOUR_FACTOR = {7:0.35,8:1.15,9:0.95,10:0.8,11:0.75,12:0.45,13:0.8,14:0.75,15:0.6,16:0.35,17:0.2,18:0.1}
WU_SURGE_SCHOOLS = {'sch-01','sch-04','sch-07'}
WU_SURGE = {8:4.5,9:3.0,10:2.0,11:1.4,12:1.1,13:1.0}
MAJORS = [s for s in SCHOOLS if s.get('start')]
ZONES = ['North','South','East','West']

now_sgt = datetime.now(timezone.utc) + timedelta(hours=8)
day = now_sgt.date()
ts = day.isoformat()
cur_min = now_sgt.hour * 60 + now_sgt.minute

def h2m(hhmm):
    h, m = hhmm.split(':')
    return int(h) * 60 + int(m)

def noise(v, pct):
    return v * (1 + random.uniform(-pct, pct))

def telemetry_value(s, t_min):
    if 'start' not in s:
        return (noise(s['lat'], 0.05), noise(s['loss'], 0.3), noise(s['jit'], 0.1))
    start = h2m(s['start'])
    bl, bo, bj = s['baseLat'], s['baseLoss'], s['baseJit']
    pl, po = s['peakLat'], s['peakLoss']
    sl, so, sj = s['lat'], s['loss'], s['jit']
    if t_min < start:
        return (noise(bl, 0.12), noise(bo, 0.3), noise(bj, 0.15))
    if t_min < start + 40:
        f = (t_min - start) / 40
        f = f * f * (3 - 2 * f)
        return (bl + (pl - bl) * f + noise(0, 1.5), bo + (po - bo) * f, bj + (sj - bj) * f)
    if t_min < start + 80:
        f = (t_min - start - 40) / 40
        f = f * f * (3 - 2 * f)
        return (pl + (sl - pl) * f + noise(0, 1.5), po + (so - po) * f, sj)
    return (noise(sl, 0.04), noise(so, 0.06), noise(sj, 0.08))

def write_jsonl(path, rows):
    with open(path, "w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")

written = {'telemetry': 0, 'app_traffic': 0, 'incidents': 0}

if 7 <= now_sgt.hour < 19:
    # --- 1. Telemetry: current 10-min bucket (idempotent) ---
    bucket = (cur_min // 10) * 10
    tpath = f"{VOL}/telemetry/telemetry_live_{ts}_{bucket//60:02d}{bucket%60:02d}.jsonl"
    if not os.path.exists(tpath) and bucket <= 18 * 60:
        rows = []
        for s in SCHOOLS:
            lat, loss, jit = telemetry_value(s, bucket)
            rows.append({"school_id": s['id'], "ts": f"{ts}T{bucket//60:02d}:{bucket%60:02d}:00",
                         "latency_ms": round(lat, 1), "jitter_ms": round(jit, 1), "loss_pct": round(loss, 3)})
        write_jsonl(tpath, rows)
        written['telemetry'] += len(rows)

    # --- 2. App traffic: current hour (idempotent) ---
    apath = f"{VOL}/app_traffic/app_traffic_live_{ts}_{now_sgt.hour:02d}.jsonl"
    if not os.path.exists(apath):
        rows = []
        f0 = HOUR_FACTOR.get(now_sgt.hour, 0.3)
        for s in SCHOOLS:
            for app, mbps in s['apps'].items():
                m = mbps * f0 * random.uniform(0.92, 1.08)
                if app == 'Windows Update' and s['id'] in WU_SURGE_SCHOOLS:
                    m *= WU_SURGE.get(now_sgt.hour, 1.0)
                rows.append({"school_id": s['id'], "ts": f"{ts}T{now_sgt.hour:02d}:00:00", "app": app, "mbps": round(m, 1)})
        write_jsonl(apath, rows)
        written['app_traffic'] += len(rows)

    # --- 3. Incidents: catch up any elapsed hour without an incident file ---
    for h in range(7, now_sgt.hour + 1):
        ipath = f"{VOL}/incidents/incidents_hour_{ts}_{h:02d}.jsonl"
        if os.path.exists(ipath) or h > 18:
            continue
        rows = []
        for s in MAJORS:
            if int(s['start'][:2]) == h:
                tl = [{"time": t, "event": e} for (t, e) in s['timeline']]
                rows.append({"incident_id": f"INC-{day.strftime('%Y%m%d')}-{s['id']}-L", "school_id": s['id'], "category": "major",
                             "severity": s['sev'], "status": s['status'], "surfaced_at": f"{ts}T{s['start']}:00",
                             "duration_min": s['dur'], "primary_app": s['prim'], "root_cause": s['rootCause'],
                             "timeline": json.dumps(tl)})
        z_maj = {}
        for s in MAJORS:
            if int(s['start'][:2]) == h:
                z_maj[s['zone']] = z_maj.get(s['zone'], 0) + 1
        for z in ZONES:
            minors = max(0, HEATMAP[z].get(h, 0) - z_maj.get(z, 0))
            zone_schools = [x for x in SCHOOLS if x['zone'] == z]
            for _ in range(minors):
                sc = random.choice(zone_schools)
                minute = random.randint(0, 59)
                rows.append({"incident_id": f"INC-M-{z}-{day.strftime('%Y%m%d')}-{h:02d}{minute:02d}-{random.randint(1000,9999)}",
                    "school_id": sc['id'], "category": "minor", "severity": "Degraded", "status": "Resolved",
                    "surfaced_at": f"{ts}T{h:02d}:{minute:02d}:00", "duration_min": random.randint(10, 45),
                    "primary_app": random.choice(APPS), "root_cause": random.choice(MINOR_CAUSES),
                    "timeline": json.dumps([{"time": f"{h:02d}:{minute:02d}:00", "event": "Automated probe flagged degraded path"}])})
        if rows:
            write_jsonl(ipath, rows)
            written['incidents'] += len(rows)

print(f"NetVision generator run at {now_sgt.strftime('%Y-%m-%d %H:%M:%S')} SGT -> wrote {written}")

# COMMAND ----------


