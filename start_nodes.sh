SESSION_NAME="mp2"
VM_USER="$1"
VM_DOMAIN_PREFIX="fa25-cs425-78"
CS_DOMAIN=".cs.illinois.edu"

REMOTE_CMD="pkill -f 'go run main.go' || true; cd g78-mp2 && go run main.go; exec $SHELL"

INITIAL_VMS=("02" "03" "04" "05")
LATER_VMS=("06" "07" "08" "09" "10")


tmux kill-session -t $SESSION_NAME 2>/dev/null

echo "🚀 Starting initial 4 VMs..."

FIRST_VM=${INITIAL_VMS[0]}
SSH_CMD_FIRST="ssh -t ${VM_USER}@${VM_DOMAIN_PREFIX}${FIRST_VM}${CS_DOMAIN} '${REMOTE_CMD}'"
tmux new-session -d -s $SESSION_NAME -n "nodes" -c ~ "${SSH_CMD_FIRST}"
tmux select-pane -T "VM-${FIRST_VM}"

for i in {1..3}; do
  vm_num=${INITIAL_VMS[$i]}
  SSH_CMD="ssh -t ${VM_USER}@${VM_DOMAIN_PREFIX}${vm_num}${CS_DOMAIN} '${REMOTE_CMD}'"
  tmux split-window -t ${SESSION_NAME}:nodes -h -c ~ "${SSH_CMD}"
  tmux select-pane -t ${SESSION_NAME}:nodes -T "VM-${vm_num}"
  tmux select-layout -t ${SESSION_NAME}:nodes tiled
done

tmux select-layout -t ${SESSION_NAME}:nodes tiled

{
  echo "Waiting 20 seconds before starting the next 5 VMs..."
  sleep 20
  echo "Starting 5 more VMs..."

  for vm_num in "${LATER_VMS[@]}"; do
    SSH_CMD="ssh -t ${VM_USER}@${VM_DOMAIN_PREFIX}${vm_num}${CS_DOMAIN} '${REMOTE_CMD}'"
    tmux split-window -t ${SESSION_NAME}:nodes -c ~ "${SSH_CMD}"
    tmux select-pane -t ${SESSION_NAME}:nodes -T "VM-${vm_num}"
    tmux select-layout -t ${SESSION_NAME}:nodes tiled
  done

  tmux select-layout -t ${SESSION_NAME}:nodes tiled
  echo "All VMs started and layout rearranged."

} &

echo "Attaching to tmux session '$SESSION_NAME'. Press (Ctrl+B then D) to detach."
tmux attach-session -t $SESSION_NAME