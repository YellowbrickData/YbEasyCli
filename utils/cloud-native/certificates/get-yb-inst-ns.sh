die () { echo "ERROR: $1" >&2 ; exit 1 ;}

KUBECTX=$(kubectl config current-context)
[[ -z $KUBECTX ]] && die "kubectl context isn't defined"

if [[ $NODB == yes ]] ; then
	YBNS='<skipped>' ; YBINST=$YBNS
elif [[ -z $YBNS || -z $YBINST ]] ; then
	YBINSTFILE=$(mktemp)
	kubectl get ybinstance -o custom-columns=NAMESPACE:.metadata.namespace,NAME:.metadata.name > $YBINSTFILE
	if [ "$(wc -l < $YBINSTFILE)" -gt 2 ] ; then
		echo "WARNING: more than one YB instance found:"
		cat $YBINSTFILE
		echo "Run the script like this: YBNS=<namespace> YBINST=<instance_name> $(basename $0)"
		exit 1
	fi
	read YBNS YBINST < <(tail -n+2 $YBINSTFILE)
	rm -f $YBINSTFILE
fi
if [[ $NOYM != yes ]] ; then
	YMNS=$(kubectl get svc -A --field-selector metadata.name=yb-manager-service --no-headers -o custom-columns=NS:.metadata.namespace)
	[[ -n $YMNS ]] || die "Yellowbrick Manager namespace not found"
else
	YMNS='<skipped>'
fi
[[ -n $YBNS && -n $YBINST ]] || die "Yellowbrick database instance/namespace not found"

echo -e "-- Current scope:\n\tKube context: $KUBECTX\n\tYellowbrick Manager namespace: $YMNS\n\tYellowbrick Instance namespace/name: $YBNS/$YBINST"
