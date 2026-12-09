{{- define "worterbuch.ingress" -}}
{{- $root := index . 0 -}}
{{- $name := index . 1 -}}
{{- $hosts := index . 2 -}}
{{- $service := index . 3 -}}
{{- $port := index . 4 -}}
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: {{ $name }}
  labels:
    {{- include "worterbuch.labels" $root | nindent 4 }}
  {{- with $root.Values.ingress.annotations }}
  annotations:
    {{- toYaml . | nindent 4 }}
  {{- end }}
spec:
  {{- with $root.Values.ingress.className }}
  ingressClassName: {{ . }}
  {{- end }}
  {{- with $root.Values.ingress.tls }}
  tls:
    {{- range . }}
    - hosts:
        {{- range .hosts }}
        - {{ . | quote }}
        {{- end }}
      secretName: {{ .secretName }}
    {{- end }}
  {{- end }}
  rules:
    {{- range $hosts }}
    - host: {{ .host | quote }}
      http:
        paths:
          {{- range .paths }}
          - path: {{ .path }}
            pathType: {{ .pathType | default "Prefix" }}
            backend:
              service:
                name: {{ $service }}
                port:
                  number: {{ $port }}
          {{- end }}
    {{- end }}
{{- end -}}

{{- if $.Values.ingress.enabled }}
---
{{ include "worterbuch.ingress" (list $ "worterbuch" $.Values.ingress.hosts "worterbuch-leader" $.Values.service.port.http) }}
{{- range $role, $config := $.Values.instances }}
{{- with $config.statsHost }}
{{- $hosts := list (dict "host" . "paths" (list (dict "path" "/" "pathType" "Prefix"))) }}
---
{{ include "worterbuch.ingress" (list $ (printf "worterbuch-%s-stats" $role) $hosts (printf "worterbuch-%s-stats" $role) $.Values.service.port.stats) }}
{{- end }}
{{- end }}
{{- end }}
