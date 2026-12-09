{{- range $role, $config := $.Values.instances }}
{{- if $.Values.storage.data.enabled }}
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: worterbuch-{{ $role }}-data
spec:
  {{- with $.Values.storage.data.className }}
  storageClassName: {{ . }}
  {{- end }}
  accessModes:
    - ReadWriteOnce
  resources:
    requests:
      storage: {{ $.Values.storage.data.size }}
{{- end }}
{{- if $.Values.storage.profiling.enabled }}
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: worterbuch-{{ $role }}-profiling
spec:
  {{- with $.Values.storage.profiling.className }}
  storageClassName: {{ . }}
  {{- end }}
  accessModes:
    - ReadWriteOnce
  resources:
    requests:
      storage: {{ $.Values.storage.profiling.size }}
{{- end }}
{{- end }}
