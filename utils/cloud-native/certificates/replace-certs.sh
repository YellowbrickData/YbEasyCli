#!/bin/bash

k() { kubectl -n "$_NS" "$@"; }

[[ -n $1 && -n $2 && ( $1 == instance || $1 == manager ) ]] || { echo "Usage: $(basename $0) <manager|instance> certs_dir" >&2 ; exit 1 ; }
[[ $1 == instance ]] && NOYM=yes || NODB=yes
source "$(dirname $0)/get-yb-inst-ns.sh"

# Round up all certs/keys
# tls.crt should contain the full chain (starting with leaf followed by all intermediaries)
# tls.key must be unencrypted
CERTS=
for F in tls.crt tls.key ; do
	[ -r "$2/$F" ] || die "$F is missing in $2"
	if [[ $F == tls.crt ]] ; then
		echo "Trust chain:"
		openssl crl2pkcs7 -nocrl -certfile "$2/$F" | openssl pkcs7 -print_certs -noout \
			| awk -F= '$1 != "" { i = index($0, "="); printf "\t%-8s: %s\n", substr($0, 1, i - 1), substr($0, i + 1) }'
	fi
	CERTS="$CERTS\"$F\":\"$(base64 -w0 < "$2/$F")\","
done

[[ $(grep -Fc 'BEGIN CERTIFICATE' "$2/tls.crt") -ge 2 ]] || die "tls.crt has no intermediaries"
[[ $(openssl x509 -in "$2/tls.crt" -noout -pubkey) == $(openssl pkey -in "$2/tls.key" -pubout) ]] || die "tls.key doesn't match tls.crt"
openssl x509 -in "$2/tls.crt" -noout -checkend 0 >/dev/null || die 'tls.crt has expired'

# All cert/key files have passed pre-flight checks by now
if [[ $1 == instance ]] ; then
	_NS=$YBNS ; _CERT=ybinst-$YBINST-instance-tls ; _SECRET=$_CERT
	PASS=$(k get secret ybinst-$YBINST-tls-secret -o jsonpath='{.data.pkcs}' | base64 -d)
	[[ -z $PASS ]] && die "keystore password secret not found"
	CRTALIAS=certificate
	TEMPDIR=$(mktemp -d) || die "creating temp dir failed"
	trap 'rm -rf "$TEMPDIR"' EXIT
	openssl pkcs12 -export -out "$TEMPDIR/keystore.p12" -inkey "$2/tls.key" -in "$2/tls.crt" -name $CRTALIAS -passout "pass:$PASS" || die "openssl pkcs12 export failed"
	POD=ybinst-$YBINST-0
	CTR=ybinst-pg
	k exec -i $POD -c $CTR -- sh -c '
		  d=$(mktemp -d) || exit 1
		  trap "rm -rf $d" EXIT
		  cat > $d/ks.p12 &&
		  keytool -importkeystore -srckeystore $d/ks.p12 -srcstoretype PKCS12 \
			  -destkeystore $d/ks.jks -deststoretype JKS \
			  -srcstorepass "$1" -deststorepass "$1" -srckeypass "$1" -destkeypass "$1" \
			  -srcalias "$2" -destalias "$2" -noprompt >&2 &&
		  cat $d/ks.jks' sh "$PASS" "$CRTALIAS" \
		  < "$TEMPDIR/keystore.p12" > "$TEMPDIR/keystore.jks" || die "keytool in $POD/$CTR failed"
	[[ -s $TEMPDIR/keystore.jks ]] || die "empty keystore.jks returned from $POD"
else
	_NS=$YMNS ; _CERT=yb-manager-cert
	_SECRET=$(k get deploy yb-manager -o jsonpath='{.spec.template.spec.volumes[?(@.name=="yb-manager-tls")].secret.secretName}')
	[[ -n $_SECRET ]] || die "Couldn't find the Yellowbrick Manager TLS secret"
fi

# Delete the cert declaration if exists
if k get cert $_CERT >/dev/null 2>&1 ; then k delete cert $_CERT || die "Couldn't delete $_CERT certificate" ; fi

RESTART=yes
if [[ $1 == instance ]] ; then
	k delete secret $_SECRET --ignore-not-found || die "Couldn't delete $_SECRET secret"
	k create secret generic $_SECRET --type=kubernetes.io/tls --from-file="$2/tls.key" --from-file="$2/tls.crt" --from-file="$TEMPDIR/keystore.p12" --from-file="$TEMPDIR/keystore.jks" || die "Couldn't create $_SECRET secret, DO NOT restart the instance!"
else # must be manager
	VER_BEFORE=$(k get secret $_SECRET -o jsonpath='{.metadata.resourceVersion}')
	k patch secret $_SECRET -p="{\"data\":{${CERTS%?}}}" || die "Patching $_SECRET secret in $_NS namespace failed"
	if [[ $VER_BEFORE == $(k get secret $_SECRET -o jsonpath='{.metadata.resourceVersion}') ]] ; then
		echo "No version change introduced by patching, no need to restart the manager pod"
		RESTART=no
	fi
fi

if [[ $RESTART == yes ]] ; then
	printf "Bounce the $1 now? [y/N] "
	read -r answer
	case $answer in
		[Yy]) if [[ $1 == instance ]]; then
				k patch ybinstance/$YBINST --type=merge -p '{"spec":{"requestedState":"Restart"}}'
			else
				k rollout restart deploy/yb-manager
			fi ;;
		*) echo "Skipping the $1 bounce" ;;
	esac
fi
