{{- define "motte-vfsd.scheduling" -}}
nodeSelector:
  {{- toYaml .selector | nindent 2 }}
{{- with .values.nodeSelectorExpressions }}
affinity:
  nodeAffinity:
    requiredDuringSchedulingIgnoredDuringExecution:
      nodeSelectorTerms:
        - matchExpressions:
            {{- toYaml . | nindent 12 }}
{{- end }}
{{- with .values.tolerations }}
tolerations:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}
