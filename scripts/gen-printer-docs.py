#!/usr/bin/env python3
# Regenerates crates/middleware/src/printers_docs.rs from a kubernetes release-1.35 checkout:
#   K8S_TREE=../kubernetes python3 scripts/gen-printer-docs.py crates/middleware/src/printers_docs.rs
import re,json,sys
import os
K=os.environ.get('K8S_TREE','../kubernetes/').rstrip('/')+'/'
src=open(K+'pkg/printers/internalversion/printers.go').read()
imports=dict(re.findall(r'^\s+(\w+) "(k8s\.io/(?:api|apimachinery)/[^"]+)"',src[:5000],re.M))
cache={}
def docs(pkg):
    if pkg in cache: return cache[pkg]
    path=K+'staging/src/'+pkg+'/types_swagger_doc_generated.go'
    t=open(path).read()
    maps={}
    for m in re.finditer(r'^var map_(\w+) = map\[string\]string\{(.*?)^\}',t,re.M|re.S):
        d={}
        for l in re.finditer(r'^\s*"([^"]+)":\s*(".*"),\s*$',m.group(2),re.M):
            d[l.group(1)]=json.loads(l.group(2))
        maps[m.group(1)]=d
    cache[pkg]=maps
    return maps
def resolve(expr):
    expr=expr.strip()
    if expr.startswith('"'):
        return json.loads(expr)
    m=re.match(r'(\w+)\.(\w+)(?:\.\w+)?\{\}(?:\.(\w+))?\.SwaggerDoc\(\)\["(\w+)"\]',expr)
    if not m: return None
    alias,typ,sub,key=m.groups()
    if alias not in imports: return None
    if sub=='InvolvedObject' or '.InvolvedObject.' in expr: typ='ObjectReference'
    return docs(imports[alias]).get(typ,{}).get(key,"")
varkind={
'podTemplate':['PodTemplate'],'podDisruptionBudget':['PodDisruptionBudget'],'replicationController':['ReplicationController'],
'replicaSet':['ReplicaSet'],'daemonSet':['DaemonSet'],'job':['Job'],'cronJob':['CronJob'],'service':['Service'],'ingress':['Ingress'],
'ingressClass':['IngressClass'],'statefulSet':['StatefulSet'],'endpoint':['Endpoints'],'secret':['Secret'],'serviceAccount':['ServiceAccount'],
'persistentVolume':['PersistentVolume'],'persistentVolumeClaim':['PersistentVolumeClaim'],'componentStatus':['ComponentStatus'],
'deployment':['Deployment'],'horizontalPodAutoscaler':['HorizontalPodAutoscaler'],'configMap':['ConfigMap'],'networkPolicy':['NetworkPolicy'],
'roleBindings':['RoleBinding'],'clusterRoleBindings':['ClusterRoleBinding'],'certificateSigningRequest':['CertificateSigningRequest'],
'lease':['Lease'],'leaseCandidate':['LeaseCandidate'],'storageClass':['StorageClass'],'volumeAttributesClass':['VolumeAttributesClass'],
'controllerRevision':['ControllerRevision'],'resourceQuota':['ResourceQuota'],'priorityClass':['PriorityClass'],'runtimeClass':['RuntimeClass'],
'volumeAttachment':['VolumeAttachment'],'endpointSlice':['EndpointSlice'],'csiNode':['CSINode'],'csiDriver':['CSIDriver'],
'csiStorageCapacity':['CSIStorageCapacity'],'mutatingWebhook':['MutatingWebhookConfiguration'],'validatingWebhook':['ValidatingWebhookConfiguration'],
'validatingAdmissionPolicy':['ValidatingAdmissionPolicy'],'validatingAdmissionPolicyBinding':['ValidatingAdmissionPolicyBinding'],
'mutatingAdmissionPolicy':['MutatingAdmissionPolicy'],'mutatingAdmissionPolicyBinding':['MutatingAdmissionPolicyBinding'],
'flowSchema':['FlowSchema'],'priorityLevel':['PriorityLevelConfiguration'],'storageVersion':['StorageVersion'],'deviceClass':['DeviceClass'],
'resourceClaim':['ResourceClaim'],'resourceClaimTemplate':['ResourceClaimTemplate'],'nodeResourceSlice':['ResourceSlice'],
'serviceCIDR':['ServiceCIDR'],'ipAddress':['IPAddress'],'storageVersionMigration':['StorageVersionMigration'],'workload':['Workload'],
'event':['Event'],
}
out=[]
body=src[src.index('func AddHandlers'):src.index('// Pass ports=nil')]
cur=None
for line in body.split('\n'):
    m=re.match(r'\t(\w+?)(?:ColumnDefinitions?|ColumnDefinitioins|ColumnDefinition)\s*(?::=|=)',line)
    if m:
        cur=m.group(1); continue
    m=re.match(r'\t(\w+)\s*:=\s*\[\]metav1\.TableColumnDefinition\{',line)
    if m: cur=m.group(1)
    c=re.match(r'\t\t\{Name: "([^"]+)",(.*)Description: (.*)\},?\s*$',line)
    if c and cur:
        name,rest,expr=c.groups()
        d=resolve(expr)
        kinds=varkind.get(cur)
        if kinds is None: continue
        if d is None: print('UNRESOLVED',cur,name,expr,file=sys.stderr); continue
        for k in kinds: out.append((k,name,d))
def rs(s): return '"'+s.replace('\\','\\\\').replace('"','\\"').replace('\n','\\n')+'"'
res=['// @generated from kubernetes release-1.35 (printers.go AddHandlers + the types_swagger_doc_generated.go\n// files it references) by a one-off script; do not edit by hand.\n',
'/// Upstream column description for (`kind`, column name), or `None`.\npub fn upstream_description(kind: &str, column: &str) -> Option<&\'static str> {\n    Some(match (kind, column) {']
seen=set()
for k,n,d in out:
    if (k,n) in seen: continue
    seen.add((k,n))
    res.append(f'        ({rs(k)}, {rs(n)}) => {rs(d)},')
res.append('        _ => return None,\n    })\n}\n')
open(sys.argv[1],'w').write('\n'.join(res))
print(len(seen),'entries')
