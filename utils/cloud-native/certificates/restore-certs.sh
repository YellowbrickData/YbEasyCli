#!/bin/bash

k() { kubectl -n "$_NS" "$@"; }

# Arguments:
# 1) Object: manager or instance
# 2) Certificate name
# 3) Secret name
restore () {
	TEMPYAML=$(mktemp --suffix=.yaml)
	trap 'rm -f "$TEMPYAML"' EXIT
	for X in secret=$3 certificate=$2 ; do
		TYPE=${X%%=*} ; NAME=${X#*=}
		F="$CERTBCK/$X.yaml"
		if [[ ! -r $F ]] ; then
			[[ $TYPE == secret ]] && die "$F is missing"
			echo "WARNING: $F is missing, but not required, so skipping it" >&2
			continue
		fi
		grep -Fv -e creationTimestamp: -e resourceVersion: -e uid: "$F" | awk '/^status:/ { skip = 1; next } /^[^ ]/ { skip = 0 } !skip' > $TEMPYAML
		echo "Replacing $1 $X"
		k delete $TYPE $NAME --ignore-not-found
		k create -f $TEMPYAML || die "Couldn't create $X in $_NS namespace for Yellowbrick $1"
		if [[ $TYPE == secret ]] ; then
			echo "Waiting 5 sec after restoring the $X"
			sleep 5
		else
			k wait --for=condition=Ready $TYPE/$NAME --timeout=30s
		fi
		k get $TYPE $NAME
	done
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
}


[[ -n $1 && -n $2 && ( $1 == instance || $1 == manager ) ]] || { echo "Usage: $(basename $0) <manager|instance> backup_certs_dir" >&2 ; exit 1 ; }
[[ $1 == instance ]] && NOYM=yes || NODB=yes
source "$(dirname $0)/get-yb-inst-ns.sh"

CERTBCK="$2"
if [[ $1 == instance ]] ; then
	_NS=$YBNS ; _CERT=ybinst-$YBINST-instance-tls ; _SECRET=$_CERT
else
	_NS=$YMNS ; _CERT=yb-manager-cert
	_SECRET=$(k get deploy yb-manager -o jsonpath='{.spec.template.spec.volumes[?(@.name=="yb-manager-tls")].secret.secretName}')
	[[ -n $_SECRET ]] || die "Couldn't find the Yellowbrick Manager TLS secret"
fi
restore $1 $_CERT $_SECRET
