// CI/CD for the object store. Jenkins only orchestrates: every step is a command from this repository
// that also runs by hand (make, ansible-playbook, tests/k8s/*.sh). Setup: docs/devops.md.
//
//   push (webhook) ─▶ preflight ▶ build + 313 tests ▶ images tagged with the commit ▶ Docker Hub
//                    ▶ Ansible deploy (rolling update) ▶ smoke test ─(fails)─▶ automatic rollback
//   nightly        ─▶ the same, plus images for amd64 + arm64 and the resilience test (faults injected
//                    into the live deployment)
//
// Portable: no user name, image repository or architecture is written here. The images go to the
// Docker Hub account of the credential, built for the architecture of the machine running the build.
pipeline {
    agent any

    triggers {
        githubPush()                      // "GitHub hook trigger for GITScm polling": every push
        cron('H 2 * * *')                 // nightly full run (multi-arch images, resilience test)
    }

    parameters {
        choice(name: 'MODE', choices: ['auto', 'quick', 'full'],
                description: 'auto: quick for a push, full for the nightly run. quick: images for this machine\'s ' +
                        'architecture + smoke test. full: amd64 + arm64 images + smoke + resilience test')
        string(name: 'DOCKERHUB_CREDENTIALS', defaultValue: 'dockerhub',
                description: 'ID of the Jenkins credential (Docker Hub username + access token); the images go to that account')
        string(name: 'VAULT_CREDENTIALS', defaultValue: 'ansible-vault-password',
                description: 'ID of the Jenkins credential (Secret file) holding the Ansible Vault password that ' +
                        'opens ansible/group_vars/all/vault.yml (the admin password of the deployment)')
        choice(name: 'K8S_OVERLAY', choices: ['minikube', 'minikube-nodeport'],
                description: 'minikube: through the Ingress (objectstore.local). minikube-nodeport: without the ingress addon')
        string(name: 'NOTIFY_EMAIL', defaultValue: '',
                description: 'Extra e-mail addresses (comma-separated) told about this build\'s result, besides ' +
                        'the authors of the commits in the build and whoever started it')
    }

    options {
        disableConcurrentBuilds()         // one deployment at a time
        buildDiscarder(logRotator(numToKeepStr: '20'))
        timeout(time: 90, unit: 'MINUTES')
        timestamps()
    }

    environment {
        K8S_NS = 'objectstore'
    }

    stages {
        stage('Checkout') {
            steps {
                checkout scm
                script {
                    // Built once, promoted as is: every build publishes and deploys an immutable tag, the commit.
                    env.IMAGE_TAG = sh(returnStdout: true, script: 'git rev-parse --short=12 HEAD').trim()
                    // Jenkins registers a new parameter only after the first build that declares it, so on that
                    // build it is empty: fall back to the defaults declared above.
                    String mode = params.MODE ?: 'auto'
                    env.DEPLOY_OVERLAY = params.K8S_OVERLAY ?: 'minikube'
                    env.DOCKERHUB_CREDENTIALS_ID = params.DOCKERHUB_CREDENTIALS ?: 'dockerhub'
                    env.VAULT_CREDENTIALS_ID = params.VAULT_CREDENTIALS ?: 'ansible-vault-password'
                    boolean nightly = !currentBuild.getBuildCauses('hudson.triggers.TimerTrigger$TimerTriggerCause').isEmpty()
                    env.FULL_RUN = (mode == 'full' || (mode == 'auto' && nightly)) ? 'true' : 'false'
                }
                echo "Commit ${env.IMAGE_TAG} on ${env.GIT_BRANCH}: ${env.FULL_RUN == 'true' ? 'full run' : 'quick run'}, overlay ${env.DEPLOY_OVERLAY}"
            }
        }

        stage('Preflight') {
            // Seconds, before the long build: every tool and the cluster must be there. Jenkins does not
            // install or start anything; it says what is missing (Ansible sets the machine up).
            steps {
                sh '''
                    missing=""
                    for tool in git docker kubectl ansible-playbook mvn make curl jq; do
                        command -v "$tool" > /dev/null 2>&1 || missing="$missing $tool"
                    done
                    if [ -n "$missing" ]; then
                        echo "Missing on this Jenkins machine:$missing   (run: make ansible-setup)"; exit 1
                    fi
                    # The build, its tests and minikube share this machine's memory: say so when it is short.
                    avail_mb=$(awk '/MemAvailable/ {print int($2 / 1024)}' /proc/meminfo 2>/dev/null || echo 0)
                    if [ "${avail_mb:-0}" -gt 0 ] && [ "$avail_mb" -lt 1500 ]; then
                        echo "WARNING: only ${avail_mb} MB of memory available for the build; tests may be slow or"
                        echo "         pods may be killed (OOM). Give the VM more memory (see docs/devops.md, Troubleshooting)."
                    fi
                    docker info > /dev/null 2>&1 || { echo "The jenkins user cannot use Docker (run: make ansible-setup, which adds it to the docker group)"; exit 1; }
                    if ! kubectl get nodes; then
                        echo "The Kubernetes cluster is not reachable. Start it as its owner: minikube start"
                        echo "(make ansible-setup installs a service that starts it at boot and gives jenkins its credentials)"
                        exit 1
                    fi
                '''
                script {
                    // Where the deployment is reached: the Ingress host, or the node's address for the NodePort.
                    env.CHECK_INTERNAL_HIDDEN = env.DEPLOY_OVERLAY == 'minikube' ? '1' : '0'
                    env.BASE_URL = env.DEPLOY_OVERLAY == 'minikube' ? 'http://objectstore.local'
                            : 'http://' + sh(returnStdout: true, script:
                                "kubectl get nodes -o jsonpath='{.items[0].status.addresses[?(@.type==\"InternalIP\")].address}'").trim() + ':30900'
                }
                echo "The deployment will be tested at ${env.BASE_URL}"
            }
        }

        stage('Build and test') {
            steps {
                // Unit tests and the in-process system tests (a real controller and 4 workers over HTTP).
                // A CI machine that also runs the cluster (and ELK) is busy: the wall-clock bounds of the
                // lock tests get more slack here. They still catch real starvation (seconds); the strict
                // 5 ms bound applies to "mvn verify" on a developer's machine.
                sh 'mvn -B -ntp verify -Dobjectstore.test.timingSlackMs=300'
            }
            post {
                always {
                    junit allowEmptyResults: true, testResults: '**/target/surefire-reports/*.xml'
                }
            }
        }

        stage('Publish images') {
            steps {
                // The token only exists inside this block, masked in the log.
                withCredentials([usernamePassword(credentialsId: env.DOCKERHUB_CREDENTIALS_ID,
                        usernameVariable: 'DOCKERHUB_USER', passwordVariable: 'DOCKERHUB_TOKEN')]) {
                    script { env.IMAGE_REPO = env.DOCKERHUB_USER }
                    sh '''
                        echo "$DOCKERHUB_TOKEN" | docker login -u "$DOCKERHUB_USER" --password-stdin
                        if [ "$FULL_RUN" = true ]; then
                            PLATFORMS=linux/amd64,linux/arm64
                        else
                            PLATFORMS=linux/$(docker version --format '{{.Server.Arch}}')
                        fi
                        if docker manifest inspect "$DOCKERHUB_USER/objectstore-worker:$IMAGE_TAG" > /dev/null 2>&1; then
                            echo "images $IMAGE_TAG are already published (a rebuild of the same commit)"
                        else
                            make publish REPO="$DOCKERHUB_USER" VERSION="$IMAGE_TAG" PLATFORMS="$PLATFORMS"
                        fi
                    '''
                }
            }
        }

        stage('Deploy to Kubernetes') {
            steps {
                script { env.DEPLOY_STARTED = 'true' }
                // Ansible role "objectstore": the admin password from the Vault into a Kubernetes Secret, the
                // manifests with these images, then it waits for the rolling update (workers one at a time,
                // each only after the previous one re-registered and resynced). The vault password is a
                // temporary file only during this step; Ansible reads it from ANSIBLE_VAULT_PASSWORD_FILE.
                withCredentials([file(credentialsId: env.VAULT_CREDENTIALS_ID, variable: 'ANSIBLE_VAULT_PASSWORD_FILE')]) {
                    sh '''
                        ansible-playbook -i ansible/inventory.ini ansible/deploy.yml \
                            -e image_repo="$IMAGE_REPO" -e image_tag="$IMAGE_TAG" -e k8s_overlay="$DEPLOY_OVERLAY"
                    '''
                }
            }
        }

        stage('Smoke test') {
            steps {
                sh 'tests/k8s/smoke.sh'
                script { env.SMOKE_PASSED = 'true' }
            }
        }

        stage('Resilience test') {
            when { environment name: 'FULL_RUN', value: 'true' }
            steps {
                sh 'tests/k8s/resilience.sh'
            }
        }
    }

    post {
        success {
            // Every build adds images and build cache; left alone they fill the disk within weeks. Kept:
            // this build's images and up to 3 GB of build cache (the next build stays fast). The older
            // images remain on Docker Hub, so a rollback pulls them again. Inside minikube, a nightly job
            // installed by Ansible (roles/minikube) removes the images no pod uses.
            sh '''
                docker image ls --format '{{.Repository}}:{{.Tag}}' \
                    | grep -E "^$IMAGE_REPO/objectstore-(controller|worker|client):" \
                    | grep -vx ".*:$IMAGE_TAG" \
                    | xargs -r docker rmi > /dev/null 2>&1 || true
                docker image prune -f > /dev/null 2>&1 || true
                docker buildx prune --builder multi -f --keep-storage 3gb > /dev/null 2>&1 || true
                docker builder prune -f --keep-storage 1gb > /dev/null 2>&1 || true
                echo "Disk after the clean-up: $(df -h / | awk 'NR==2 {print $4 " free of " $2}')"
            '''
        }
        failure {
            script {
                // A failed deployment or smoke test means the new images are bad: back to the previous ones
                // (itself a rolling update). A failed resilience test is reported, not rolled back. Only what
                // already runs this build's tag is undone: if the deploy failed before applying anything,
                // undoing would replace the working version with an older one.
                if (env.DEPLOY_STARTED == 'true' && env.SMOKE_PASSED != 'true') {
                    sh '''
                        for r in statefulset/controller statefulset/worker deployment/toolbox; do
                            image=$(kubectl -n "$K8S_NS" get "$r" -o jsonpath='{.spec.template.spec.containers[0].image}' 2>/dev/null || true)
                            case "$image" in
                                *":$IMAGE_TAG") kubectl -n "$K8S_NS" rollout undo "$r" || true ;;
                                *) echo "$r runs $image, not this build's images: left as it is" ;;
                            esac
                        done
                    '''
                }
            }
        }
        always {
            sh 'docker logout > /dev/null 2>&1 || true'
            sh 'kubectl -n "$K8S_NS" get pods -o wide || true'
        }
        // An e-mail for every build. "cleanup" runs last, so the mail can say whether a rollback happened.
        cleanup {
            script {
                String result = currentBuild.currentResult                // SUCCESS, FAILURE, ABORTED or UNSTABLE
                def previous = currentBuild.previousBuild
                boolean fixed = result == 'SUCCESS' && previous != null && previous.result != 'SUCCESS'
                sendBuildMail(fixed ? 'FIXED' : result, result != 'SUCCESS')   // the log is attached when it failed
            }
        }
    }
}

/** E-mails the build's result (Email Extension plugin); a mail problem never changes the build's result. */
void sendBuildMail(String status, boolean attachLog) {
    String commit = env.IMAGE_TAG ?: 'unknown'
    String rolledBack = (status != 'FIXED' && status != 'SUCCESS' && env.DEPLOY_STARTED == 'true' && env.SMOKE_PASSED != 'true')
            ? '<p>The deployment was rolled back to the previous images.</p>' : ''
    try {
        emailext(
            // NOTIFY_EMAIL for one build; BUILD_MAIL_TO (Manage Jenkins → System → Global properties →
            // Environment variables) for every build, including the ones a push starts.
            to: "${params.NOTIFY_EMAIL ?: ''},${env.BUILD_MAIL_TO ?: ''}".replaceAll('^,+|,+$', ''),
            recipientProviders: [culprits(), developers(), requestor()],
            subject: "[Jenkins] ${status}: ${env.JOB_NAME} #${env.BUILD_NUMBER} (${env.GIT_BRANCH ?: ''} ${commit})",
            mimeType: 'text/html',
            attachLog: attachLog,
            compressLog: true,
            body: """<p><b>${status}</b>: ${env.JOB_NAME} #${env.BUILD_NUMBER}, ${env.FULL_RUN == 'true' ? 'full run' : 'quick run'}</p>
<p>Branch ${env.GIT_BRANCH ?: '?'}, commit ${commit}, images tagged ${commit}</p>
${rolledBack}
<p>Build: <a href="${env.BUILD_URL}">${env.BUILD_URL}</a><br>
Console: <a href="${env.BUILD_URL}console">${env.BUILD_URL}console</a><br>
Tests: <a href="${env.BUILD_URL}testReport">${env.BUILD_URL}testReport</a></p>
<p>Last lines of the log:</p><pre>\${BUILD_LOG, maxLines=40, escapeHtml=true}</pre>"""
        )
    } catch (Throwable e) {
        echo "E-mail not sent (${e.class.simpleName}: ${e.message}); install the Email Extension plugin and set up SMTP"
    }
}
