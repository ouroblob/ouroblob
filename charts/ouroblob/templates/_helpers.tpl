{{/* The name of a part of the release, such as `ouroblob-node` for `node`. */}}
{{- define "ouroblob.name" -}}
{{- $release := .root.Release.Name | trunc 40 | trimSuffix "-" -}}
{{- if contains "ouroblob" $release }}{{ $release }}{{ else }}{{ $release }}-ouroblob{{ end }}-{{ .part }}
{{- end }}

{{/* The labels that a part is found by. They never change. */}}
{{- define "ouroblob.selector" -}}
app.kubernetes.io/name: ouroblob
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .part }}
{{- end }}

{{- define "ouroblob.labels" -}}
{{ include "ouroblob.selector" . }}
app.kubernetes.io/version: {{ .root.Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .root.Release.Service }}
helm.sh/chart: {{ .root.Chart.Name }}-{{ .root.Chart.Version }}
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
