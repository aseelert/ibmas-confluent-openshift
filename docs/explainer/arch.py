#!/usr/bin/env python3
"""Generates arch.svg (architecture, left to right). Run by build.py."""
import os
o=[]
def esc(s): return s.replace('&','&amp;')
def txt(x,y,s,c='t2',extra=''): o.append(f'<text x="{x}" y="{y}" class="{c}" {extra}>{esc(s)}</text>')
def ctr(x,y,w,h,label,lx=None):
    o.append(f'<rect class="ctr" x="{x}" y="{y}" width="{w}" height="{h}" rx="18"/>')
    txt(x+14,y+20,label,'cl')
def box(x,y,w,h,k,cls,t,l1='',l2='',dash=False):
    o.append(f'<g class="nd n-{cls}{" dash" if dash else ""}" data-k="{k}" tabindex="0" role="button" aria-label="{esc(t)}"><rect class="box" x="{x}" y="{y}" width="{w}" height="{h}" rx="12"/><rect class="acc" x="{x}" y="{y}" width="5" height="{h}" rx="3"/>')
    txt(x+16,y+22,t,'t1')
    if l1: txt(x+16,y+38,l1)
    if l2: txt(x+16,y+51,l2)
    o.append('</g>')
def chip(x,y,w,k,cls,t,h=24):
    o.append(f'<g class="nd n-{cls}" data-k="{k}" tabindex="0" role="button" aria-label="{esc(t)}"><rect class="box" x="{x}" y="{y}" width="{w}" height="{h}" rx="8"/>')
    txt(x+w/2,y+h/2+4,t,'t2',f'text-anchor="middle" style="font-weight:600;fill:var(--text)"')
    o.append('</g>')
n=[0]
def arrow(d,cls,delay,badge=None,bx=None,by=None,dash=False):
    n[0]+=1;i=n[0]
    o.append(f'<path class="ar ar-{cls}" id="a{i}" d="{d}" marker-end="url(#ah2)"{" stroke-dasharray=\"5 4\"" if dash else ""}/>')
    o.append(f'<circle r="4" class="dot ar-{cls}" opacity="0"><animate attributeName="opacity" values="0;1;1;0" keyTimes="0;0.08;0.92;1" dur="3s" begin="{delay}s" repeatCount="indefinite"/><animateMotion dur="3s" begin="{delay}s" repeatCount="indefinite"><mpath href="#a{i}"/></animateMotion></circle>')
    if badge: o.append(f'<g><circle class="bg" cx="{bx}" cy="{by}" r="9"/><text x="{bx}" y="{by+4}" class="bd">{badge}</text></g>')
def line(d,cls='mu'):
    o.append(f'<path class="ar ar-{cls}" d="{d}" stroke-dasharray="4 4" style="opacity:.7"/>')

o.append('<svg id="asvg" class="dg" viewBox="0 0 1120 640" role="group" aria-label="Architecture left to right"><defs><marker id="ah2" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0 0 L10 5 L0 10 z" style="fill:var(--arrow)" stroke="none"/></marker></defs>')

# column titles
for x,s in [(14,'1 · SOURCES'),(196,'2 · KAFKA CONNECT'),(488,'3 · KAFKA CLUSTER'),(884,'4 · FLINK')]:
    txt(x,22,s,'lt',f'style="fill:var(--text3)"')

# col 1
box(14,70,150,70,'gen','gen','Generators','insurance app, retail','pod, shell loop')
box(14,200,150,70,'pg','db','PostgreSQL','tables + WAL log','1 pod')
arrow('M89 142 V198','pu',0.2,'1',89,170)

# col 2: Connect cluster
ctr(196,36,260,320,'CONNECT CLUSTER · 2 pods')
box(210,64,232,120,'worker','con','Worker pod 0','runs tasks, shares the work')
chip(222,118,208,'task','con','retail-postgres · task 0')
chip(222,148,208,'task','con','datagen · task 0')
box(210,200,232,120,'worker','con','Worker pod 1','takes over if pod 0 dies')
chip(222,254,208,'task','con','insurance-postgres · task 0')
chip(222,284,208,'spare','db','free capacity for more tasks')
txt(210,342,'Connector = job description, task = piece of work','t2')
arrow('M166 236 H208','gr',0.7,'2',187,222)

# col 3: KRaft
ctr(488,36,360,104,'KRAFT CONTROLLERS · 3 pods')
for i in range(3):
    chip(504+i*108,70,98,'ctl','gen','controller '+str(i),h=34)
txt(504,126,'topics, partitions, leaders, ACLs, who is alive','t2')
# Kafka
ctr(488,176,360,230,'KAFKA BROKERS · 3 pods')
heads=['broker 0','broker 1','broker 2']
for i in range(3):
    x=504+i*108
    o.append(f'<g class="nd n-con" data-k="broker" tabindex="0" role="button" aria-label="broker {i}"><rect class="box" x="{x}" y="206" width="98" height="186" rx="12"/>')
    txt(x+49,226,heads[i],'t1','text-anchor="middle"')
    o.append('</g>')
    for p in range(3):
        role=(p-i)%3  # 0 leader
        # partition p has leader on broker p; broker i holds replica of p
        isL=(p==i)
        chip(x+8,242+p*44,82,'part','gen' if isL else 'db',f'P{p} '+('leader' if isL else 'copy'),h=34)
txt(504,424,'topic = P0 + P1 + P2','t2','style="font-weight:600;fill:var(--text)"')
txt(504,440,'each partition: 3 copies','t2')
line('M668 140 V176')
txt(676,162,'who leads what','t2','style="font-style:italic"')
# SR + C3
box(488,466,170,70,'sr','br','Schema Registry','2 pods, schemas in','topic _schemas')
box(678,466,170,70,'c3','si','Control Center','1 pod, web UI,','own Prometheus')
line('M640 466 V406')
txt(648,452,'schemas','t2','style="font-style:italic"')
line('M763 466 V406')
txt(770,452,'metrics','t2','style="font-style:italic"')

# arrows connect -> kafka
arrow('M444 204 H486','bl',1.2,'3',466,190)
arrow('M444 250 H486','bl',1.4)
# col 4 Flink
ctr(884,36,222,370,'FLINK · pods per job')
box(898,64,194,70,'cmf','fl','CMF pod','manager, runs','your SQL files')
box(898,152,194,100,'fjob','fl','Job: silver','job manager pod +','task manager pod','')
box(898,268,194,100,'fjob','fl','Job: gold','join and count,','state + checkpoints')
arrow('M850 262 H896','te',1.8,'4',873,248)
arrow('M896 340 H850','go',2.4,'5',873,326)
txt(884,430,'results go back into Kafka as new topics:','t2')
txt(884,446,'silver (clean) and gold (numbers)','t2','style="font-weight:600;fill:var(--text)"')
# monitoring line
box(884,490,222,60,'prom','si','Prometheus (OpenShift)','scrapes all pods, alerts')
line('M848 520 H882')
# footer
txt(14,596,'Solid arrows: data.  Dashed lines: metadata, schemas and metrics.  Every box is a pod unless it says task, partition or connector.','t2','style="fill:var(--text2)"')
txt(14,616,'Click any box.','t2','style="fill:var(--text3)"')
o.append('</svg>')
open(os.path.join(os.path.dirname(os.path.abspath(__file__)),'arch.svg'),'w').write(''.join(o))
