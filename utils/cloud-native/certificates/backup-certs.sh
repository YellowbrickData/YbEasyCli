#!/bin/bash

# Arguments:
# 1) Object: Manager or Instance
# 2) The object namespace
# 3) Metadata for field selector
# 4) Certificate name
# 5) Secret name
backup () {
	if [[ $1 == Manager ]] ; then
		SCOPE=-A ; PORT=443 ; OSSLARGS=
	else
		SCOPE="-n $2" ; PORT=5432 ; OSSLARGS='-starttls postgres'
	fi
	read _HOST _IP _NS < <(kubectl get svc $SCOPE --field-selector metadata.name=$3 --no-headers -o custom-columns=$LBCOLUMNS)
	[[ -n $_IP && -n $_HOST ]] || die "Yellowbrick $1 hostname/IP not found"
	[[ $_IP == '<none>' ]] && ENDPOINT=$_HOST || ENDPOINT=$_IP
	[[ $ENDPOINT == '<none>' ]] && die "Yellowbrick $1 load balancer has no address yet"
	echo "Yellowbrick $1 endpoint : $ENDPOINT"
	openssl s_client -connect $ENDPOINT:$PORT -servername $ENDPOINT -showcerts $OSSLARGS </dev/null 2>/dev/null >$CERTBCK/$1-$ENDPOINT.pem
	openssl x509 -in $CERTBCK/$1-$ENDPOINT.pem -noout -serial -subject -issuer -dates
	kubectl -n $_NS get certificate $4 -o yaml > $CERTBCK/certificate=$4.tmp 2>/dev/null \
		|| echo "WARNING: Couldn't get Yellowbrick $1 certificate definition, skipping it" >&2 ;
	kubectl -n $_NS get secret $5 -o yaml > $CERTBCK/secret=$5.tmp || die "Couldn't get Yellowbrick $1 secret definition"
	# strip last applied config if any
	for T in $CERTBCK/*.tmp ; do
		[ -s $T ] && awk '/^    kubectl\.kubernetes\.io\/last-applied-configuration:/ { skip = 1; next }
		skip && /^      / { next }
		{ skip = 0; print }' $T > ${T%.*}.yaml
		rm $T
	done
}

source "$(dirname $0)/get-yb-inst-ns.sh"

YMSECRET=$(kubectl -n $YMNS get deploy yb-manager -o jsonpath='{.spec.template.spec.volumes[?(@.name=="yb-manager-tls")].secret.secretName}')
[[ -n $YMSECRET ]] || die "Couldn't find the Yellowbrick Manager TLS secret"

CERTBCK=certs-$(date +%Y%m%d-%H%M%S)
mkdir -p $CERTBCK

LBCOLUMNS='HOST:.status.loadBalancer.ingress[*].hostname,IP:.status.loadBalancer.ingress[*].ip,NS:.metadata.namespace'

echo '-- Backing up Manager certificate/secret'
backup Manager $YMNS yb-manager-service yb-manager-cert $YMSECRET
echo '-- Backing up Instance certificate/secret'
backup Instance $YBNS ybinst-$YBINST ybinst-$YBINST-instance-tls ybinst-$YBINST-instance-tls

echo "-- Certs saved in $CERTBCK"
