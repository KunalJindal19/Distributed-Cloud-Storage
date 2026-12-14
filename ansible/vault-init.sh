#!/usr/bin/env bash
# Creates the deployment's secrets file, group_vars/all/vault.yml, encrypted with Ansible Vault (AES-256).
# Run once: make vault-init. The encrypted file is committed; the password that opens it never is:
#
#   ansible/.vault-pass    the vault password, on this machine only (git ignores it, mode 600);
#                          Jenkins gets the same password as the credential "ansible-vault-password"
#
# Afterwards: make vault-edit (change a secret), make vault-view (show them).
set -euo pipefail
cd "$(dirname "$0")"
command -v ansible-vault > /dev/null || { echo "ansible-vault is missing: sudo apt install -y ansible" >&2; exit 1; }

VAULT=group_vars/all/vault.yml
PASS_FILE=.vault-pass

if [ -e "$VAULT" ]; then
    echo "$VAULT already exists. Change a secret with: make vault-edit" >&2
    exit 1
fi

if [ -s "$PASS_FILE" ]; then
    echo "Using the vault password in ansible/$PASS_FILE"
else
    read -rsp "Choose the vault password (it opens the secrets; you will give it to Jenkins too): " pass; echo
    read -rsp "Type it again: " again; echo
    if [ -z "$pass" ] || [ "$pass" != "$again" ]; then
        echo "The two entries are empty or differ: nothing written." >&2
        exit 1
    fi
    (umask 077 && printf '%s\n' "$pass" > "$PASS_FILE")
    echo "Saved in ansible/$PASS_FILE (only on this machine)"
fi

read -rsp "Password of the object store's admin account (empty: generate one): " admin; echo
if [ -z "$admin" ]; then
    admin=$(head -c 24 /dev/urandom | base64 | tr -d '/+=' | head -c 20)
    echo "Generated an admin password (make vault-view shows it)"
fi
if [ ${#admin} -lt 8 ]; then
    echo "The admin password needs at least 8 characters: nothing written." >&2
    exit 1
fi

quoted=${admin//"'"/"''"}         # YAML single quotes: a quote is written twice
plain=$(mktemp)
trap 'rm -f "$plain"' EXIT
chmod 600 "$plain"
cat > "$plain" <<EOF
# Secrets of the deployment. Encrypted: change with "make vault-edit", read with "make vault-view".
# The admin account of the object store (ADMIN_PASSWORD; the account is admin@gmail.com).
vault_admin_password: '${quoted}'
EOF
ansible-vault encrypt --vault-password-file "$PASS_FILE" --output "$VAULT" "$plain" > /dev/null

echo
echo "Created ansible/$VAULT:"
head -1 "$VAULT"
echo
echo "Next:"
echo "  1. commit it:   git add ansible/$VAULT && git commit -m 'Secrets in Ansible Vault' && git push"
echo "  2. Jenkins:     Manage Jenkins > Credentials > Add > Kind 'Secret file', ID 'ansible-vault-password',"
echo "                  file: ansible/$PASS_FILE"
echo "  3. deploy:      make ansible-deploy   (the admin password is applied when the controller restarts)"
