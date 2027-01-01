{{/* The name of a part of the release, such as `ouroblob-node` for `node`. */}}
{{- define "ouroblob.name" -}}
{{- $release := .root.Release.Name | trunc 40 | trimSuffix "-" -}}
{{- if contains "ouroblob" $release }}{{ $release }}{{ else }}{{ $release }}-ouroblob{{ end }}-{{ .part }}
{{- end }}

{{/* The labels that all pods of the release have. They never change. */}}
{{- define "ouroblob.releaseSelector" -}}
app.kubernetes.io/name: ouroblob
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/* The labels that a part is found by. They never change. */}}
{{- define "ouroblob.selector" -}}
{{ include "ouroblob.releaseSelector" .root }}
app.kubernetes.io/component: {{ .part }}
{{- end }}

{{- define "ouroblob.labels" -}}
{{ include "ouroblob.selector" . }}
app.kubernetes.io/version: {{ .root.Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .root.Release.Service }}
helm.sh/chart: {{ .root.Chart.Name }}-{{ .root.Chart.Version }}
{{- with .root.Values.commonLabels }}
{{ toYaml . }}
{{- end }}
{{- end }}

{{/* The labels of the pods of a part. */}}
{{- define "ouroblob.podLabels" -}}
{{ include "ouroblob.selector" . }}
{{- with .root.Values.commonLabels }}
{{ toYaml . }}
{{- end }}
{{- end }}

{{/* What all pods are allowed to do. They can write to their volumes. */}}
{{- define "ouroblob.podSecurity" -}}
runAsNonRoot: true
runAsUser: 65532
runAsGroup: 65532
fsGroup: 65532
fsGroupChangePolicy: OnRootMismatch
seccompProfile: {{ toJson .Values.seccompProfile }}
{{- end }}

{{- define "ouroblob.containerSecurity" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities: {drop: [ALL]}
{{- end }}

{{- define "ouroblob.image" -}}
{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}
{{- end }}

{{/* How to reach the state of the cluster. */}}
{{- define "ouroblob.oxiaConfig" -}}
[oxia]
{{- if .Values.oxia.address }}
address = {{ .Values.oxia.address | quote }}
namespace = {{ .Values.oxia.namespace | quote }}
{{- if .Values.oxia.tokenSecret }}
token = "${file:/etc/ouroblob-oxia-token/token}"
{{- end }}
{{- if .Values.oxia.tlsSecret }}

[oxia.tls]
ca = "${file:/etc/ouroblob-oxia-tls/ca.crt}"
{{- if .Values.oxia.clientCertificate }}
certificate = "${file:/etc/ouroblob-oxia-tls/tls.crt}"
key = "${file:/etc/ouroblob-oxia-tls/tls.key}"
{{- end }}
{{- end }}
{{- else if or .Values.oxia.tokenSecret .Values.oxia.tlsSecret }}
{{- fail "`oxia.tokenSecret` and `oxia.tlsSecret` are for an Oxia of yours, with `oxia.address`: the one of the chart knows neither a login nor TLS" }}
{{- else }}
address = "{{ include "ouroblob.name" (dict "root" . "part" "oxia") }}:6648"
namespace = "default"
{{- end }}
{{- end }}

{{/* Where a program shows how it is. */}}
{{- define "ouroblob.metricsConfig" -}}
{{- if .Values.metrics.enabled }}
[metrics]
listen = "0.0.0.0:7002"
{{- end }}
{{- end }}

{{/* The name of the secret that all parts of the cluster know. */}}
{{- define "ouroblob.clusterSecret" -}}
{{ .Values.cluster.existingSecret | default (include "ouroblob.name" (dict "root" . "part" "cluster")) }}
{{- end }}

{{/* How the parts of the cluster know each other. */}}
{{- define "ouroblob.clusterConfig" -}}
{{- if and .Values.cluster.tlsStep (not .Values.cluster.tlsSecret) }}
{{- fail "`cluster.tlsStep` needs `cluster.tlsSecret`: nothing would be encrypted without it" }}
{{- end }}
[cluster]
secret = "${file:/etc/ouroblob-cluster/secret}"
old_secret = "${file:/etc/ouroblob-cluster/old-secret}"
insecure_internal = {{ .Values.cluster.insecureInternal }}
{{- if .Values.cluster.tlsSecret }}

[cluster.tls]
ca = "${file:/etc/ouroblob-tls/ca.crt}"
certificate = "${file:/etc/ouroblob-tls/tls.crt}"
key = "${file:/etc/ouroblob-tls/tls.key}"
{{- with .Values.cluster.tlsStep }}
step = {{ quote . }}
{{- end }}
{{- end }}
{{- end }}

{{- define "ouroblob.nodeConfig" -}}
index = ${POD_INDEX}
zone = "${ZONE:-{{ .Values.node.zone }}}"
allow_unmounted = {{ .Values.node.allowUnmounted }}
{{- with .Values.node.reserve }}
reserve = {{ . | quote }}
{{- end }}

{{- $host := printf "${POD_NAME}.%s.%s.svc" (include "ouroblob.name" (dict "root" . "part" "node")) .Release.Namespace }}

[server]
listen = "0.0.0.0:7000"
advertise = "{{ $host }}:7000"
internal_listen = "0.0.0.0:7001"
internal_advertise = "{{ $host }}:7001"
sync = {{ .Values.node.sync }}

{{ include "ouroblob.oxiaConfig" . }}
{{ include "ouroblob.metricsConfig" . }}

{{ include "ouroblob.clusterConfig" . }}
{{- end }}

{{/* How the gateway and the compactor reach the archive. More can follow in the table. */}}
{{- define "ouroblob.archiveConfig" -}}
{{- with .Values.archive }}
[archive]
endpoint = {{ required "`archive.bucket` needs `archive.endpoint`" .endpoint | quote }}
bucket = {{ quote .bucket }}
prefix = {{ quote .prefix }}
access_key = "${file:/etc/ouroblob-archive/access-key}"
secret_key = "${file:/etc/ouroblob-archive/secret-key}"
bucket_in_host = {{ .bucketInHost }}
{{- with .region }}
region = {{ quote . }}
{{- end }}
{{- if .caSecret }}
ca = "${file:/etc/ouroblob-archive-ca/ca.crt}"
{{- end }}
{{- end }}
{{- end }}

{{- define "ouroblob.archiveVolumes" -}}
{{- if .Values.archive.bucket }}
- name: archive
  secret:
    secretName: {{ required "`archive.bucket` needs `archive.existingSecret`" .Values.archive.existingSecret }}
    defaultMode: 0440
{{- with .Values.archive.caSecret }}
- name: archive-ca
  secret: {secretName: {{ . }}, defaultMode: 0440}
{{- end }}
{{- end }}
{{- end }}

{{- define "ouroblob.archiveMounts" -}}
{{- if .Values.archive.bucket }}
- {name: archive, mountPath: /etc/ouroblob-archive}
{{- if .Values.archive.caSecret }}
- {name: archive-ca, mountPath: /etc/ouroblob-archive-ca}
{{- end }}
{{- end }}
{{- end }}

{{/* The files that all parts have, and where they are. They change while the pods run. */}}
{{- define "ouroblob.volumes" -}}
- name: config
  configMap: {name: {{ include "ouroblob.name" . }}}
- name: cluster
  secret: {secretName: {{ include "ouroblob.clusterSecret" .root }}, defaultMode: 0440}
{{- with .root.Values.cluster.tlsSecret }}
- name: tls
  secret: {secretName: {{ . }}, defaultMode: 0440}
{{- end }}
{{- with .root.Values.oxia.tokenSecret }}
- name: oxia-token
  secret: {secretName: {{ . }}, defaultMode: 0440}
{{- end }}
{{- with .root.Values.oxia.tlsSecret }}
- name: oxia-tls
  secret: {secretName: {{ . }}, defaultMode: 0440}
{{- end }}
{{- end }}

{{- define "ouroblob.volumeMounts" -}}
- {name: config, mountPath: /etc/ouroblob}
- {name: cluster, mountPath: /etc/ouroblob-cluster}
{{- if .root.Values.cluster.tlsSecret }}
- {name: tls, mountPath: /etc/ouroblob-tls}
{{- end }}
{{- if .root.Values.oxia.tokenSecret }}
- {name: oxia-token, mountPath: /etc/ouroblob-oxia-token}
{{- end }}
{{- if .root.Values.oxia.tlsSecret }}
- {name: oxia-tls, mountPath: /etc/ouroblob-oxia-tls}
{{- end }}
{{- end }}

{{/* The zone of the machine that a pod runs on, which Kubernetes tells the pod as a label from
1.35 on. Before, or if the machine has none, it is empty. */}}
{{- define "ouroblob.zoneVariable" -}}
- name: ZONE
  valueFrom:
    fieldRef: {fieldPath: "metadata.labels['topology.kubernetes.io/zone']"}
{{- end }}

{{/* On which machines the pods of a part run: where the values say, and otherwise on
different ones, in as many zones as there are, if there are enough. That of Oxia is only one, and it
is not to start again for nothing at an upgrade. */}}
{{- define "ouroblob.place" -}}
{{- with (index .root.Values (eq .part "gateway" | ternary "s3" .part)).nodeSelector }}
nodeSelector: {{- toYaml . | nindent 2 }}
{{- end }}
{{- if .root.Values.affinity }}
affinity: {{- toYaml .root.Values.affinity | nindent 2 }}
{{- else }}
affinity:
  podAntiAffinity:
    preferredDuringSchedulingIgnoredDuringExecution:
      - weight: 100
        podAffinityTerm:
          topologyKey: kubernetes.io/hostname
          labelSelector:
            matchLabels: {{- include "ouroblob.selector" . | nindent 14 }}
{{- if ne .part "oxia" }}
topologySpreadConstraints:
  - maxSkew: 1
    topologyKey: topology.kubernetes.io/zone
    whenUnsatisfiable: ScheduleAnyway
    labelSelector:
      matchLabels: {{- include "ouroblob.selector" . | nindent 8 }}
{{- end }}
{{- end }}
{{- end }}

{{/* What `s3` has in the values. `gateway` was its name before 0.3.0: what somebody still sets
there counts more than `s3`, which has the defaults. Each template that uses `s3` starts with this. */}}
{{- define "ouroblob.oldNames" -}}
{{- $s3 := .Values.s3 | default dict }}
{{- include "ouroblob.overwrite" (dict "values" $s3 "by" (.Values.gateway | default dict)) }}
{{- $_ := set .Values "s3" $s3 }}
{{- end }}

{{/* Sprig's `mergeOverwrite` would pass over what is false or empty. */}}
{{- define "ouroblob.overwrite" -}}
{{- $values := .values }}
{{- range $name, $value := .by }}
{{- $old := index $values $name }}
{{- if and (kindIs "map" $value) (kindIs "map" $old) }}
{{- include "ouroblob.overwrite" (dict "values" $old "by" $value) }}
{{- else if kindIs "invalid" $value }}
{{- $_ := unset $values $name }}
{{- else }}
{{- $_ := set $values $name $value }}
{{- end }}
{{- end }}
{{- end }}

{{/* The name of the secret with the keys of S3. */}}
{{- define "ouroblob.keys" -}}
{{ .Values.s3.existingSecret | default (include "ouroblob.name" (dict "root" . "part" "gateway")) }}
{{- end }}

{{/* Its section has the old name, which images before 0.3.0 know, too. */}}
{{- define "ouroblob.gatewayConfig" -}}
zone = "${ZONE:-{{ .Values.node.zone }}}"

{{ include "ouroblob.oxiaConfig" . }}
{{ include "ouroblob.metricsConfig" . }}

{{ include "ouroblob.clusterConfig" . }}

[gateway]
listen = "0.0.0.0:9000"
{{- with .Values.s3.domain }}
domain = {{ quote . }}
{{- end }}
{{- with .Values.s3.region }}
region = {{ quote . }}
{{- end }}
{{- with .Values.s3.threads }}
threads = {{ int . }}
{{- end }}
{{- with .Values.s3.maxConnections }}
max_connections = {{ int . }}
{{- end }}
{{- with .Values.s3.bufferMib }}
buffer_mib = {{ int . }}
{{- end }}

{{- if .Values.s3.tlsSecret }}

[gateway.tls]
certificate = "${file:/etc/ouroblob-gateway-tls/tls.crt}"
key = "${file:/etc/ouroblob-gateway-tls/tls.key}"
{{- end }}

[[gateway.keys]]
access_key = "${file:/etc/ouroblob-keys/access-key}"
secret_key = "${file:/etc/ouroblob-keys/secret-key}"
{{- range $_, $key := .Values.s3.moreKeys }}

[[gateway.keys]]
access_key = {{ quote $key.accessKey }}
secret_key = "${file:/etc/ouroblob-keys-of/{{ $key.existingSecret }}/secret-key}"
secret_is_for = "${file:/etc/ouroblob-keys-of/{{ $key.existingSecret }}/access-key}"
read_only = {{ $key.readOnly | default false }}
{{- if hasKey $key "buckets" }}
buckets = {{ toJson $key.buckets }}
{{- end }}
{{- end }}
{{- if .Values.archive.bucket }}

{{ include "ouroblob.archiveConfig" . }}
{{- with .Values.archive.readTimeout }}
timeout = {{ quote . }}
{{- end }}
{{- end }}
{{- end }}

{{- define "ouroblob.compactorConfig" -}}
{{- $compactor := .Values.compactor -}}
{{- range $key, $value := dict "interval" $compactor.interval "min_age" $compactor.minAge "delete_delay" $compactor.deleteDelay "repair_after" $compactor.repairAfter "check_interval" $compactor.checkInterval }}
{{- with $value }}
{{ $key }} = {{ quote . }}
{{- end }}
{{- end }}
{{- range $key, $value := dict "max_used" $compactor.maxUsed "max_difference" $compactor.maxDifference "zone_safe_groups" $compactor.zoneSafeGroups "max_rate" $compactor.maxRate "repair_rate" $compactor.repairRate "max_memory" $compactor.maxMemory }}
{{- if ne (toString $value) "" }}
{{ $key }} = {{ $value }}
{{- end }}
{{- end }}

{{ include "ouroblob.oxiaConfig" . }}
{{ include "ouroblob.metricsConfig" . }}

{{ include "ouroblob.clusterConfig" . }}
{{- if .Values.archive.bucket }}

{{ include "ouroblob.archiveConfig" . }}
{{- with .Values.archive.after }}
after = {{ quote . }}
{{- end }}
{{- with .Values.archive.keep }}
keep = {{ quote . }}
{{- end }}
{{- with .Values.archive.wait }}
wait = {{ quote . }}
{{- end }}
{{- end }}
{{- end }}
