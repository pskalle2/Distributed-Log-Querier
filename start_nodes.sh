#!/bin/bash
# This script reliably starts processes on multiple VMs using tmux.
# It preserves Ctrl+C functionality by executing an interactive shell
# after the initial command completes or is interrupted.

# --- Configuration ---
SESSION_NAME="mp2"
VM_USER="$1"
VM_DOMAIN_PREFIX="fa25-cs425-78"
CS_DOMAIN=".cs.illinois.edu"

# The command to be executed remotely.
# After the initial commands run, 'exec $SHELL' starts a new interactive shell,
# keeping the pane open and allowing Ctrl+C to work as expected.
REMOTE_CMD="pkill -f 'go run main.go' || true; cd g78-mp2 && go run main.go; exec $SHELL"

# Arrays for VM host numbers, making them easier to manage
INITIAL_VMS=("02" "03" "04" "05")
LATER_VMS=("06" "07" "08" "09" "10")

# --- Script Logic ---

# Kill any existing session to ensure a clean start
tmux kill-session -t $SESSION_NAME 2>/dev/null

# --- Create Initial 4 Panes ---
echo "🚀 Starting initial 4 VMs..."

# Create the first pane/session
FIRST_VM=${INITIAL_VMS[0]}
SSH_CMD_FIRST="ssh -t ${VM_USER}@${VM_DOMAIN_PREFIX}${FIRST_VM}${CS_DOMAIN} '${REMOTE_CMD}'"
tmux new-session -d -s $SESSION_NAME -n "nodes" -c ~ "${SSH_CMD_FIRST}"
tmux select-pane -T "VM-${FIRST_VM}"

# Create the next 3 panes by splitting the window
for i in {1..3}; do
  vm_num=${INITIAL_VMS[$i]}
  SSH_CMD="ssh -t ${VM_USER}@${VM_DOMAIN_PREFIX}${vm_num}${CS_DOMAIN} '${REMOTE_CMD}'"
  tmux split-window -t ${SESSION_NAME}:nodes -h -c ~ "${SSH_CMD}"
  tmux select-pane -t ${SESSION_NAME}:nodes -T "VM-${vm_num}"
  tmux select-layout -t ${SESSION_NAME}:nodes tiled
done

# Ensure the initial 4 panes are balanced
tmux select-layout -t ${SESSION_NAME}:nodes tiled

# --- Create 5 More Panes After a Delay ---
# Run this part in the background so 'tmux attach' can happen immediately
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

  # Final layout balance after all panes are created
  tmux select-layout -t ${SESSION_NAME}:nodes tiled
  echo "All VMs started and layout rearranged."

} &

# --- Attach to Session ---
echo "Attaching to tmux session '$SESSION_NAME'. Press (Ctrl+B then D) to detach."
tmux attach-session -t $SESSION_NAME