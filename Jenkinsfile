// CI/CD for the object store: every push builds, tests, publishes the images to Docker Hub, deploys
// them to minikube with Ansible (a rolling update) and tests the running deployment.
//
//   GitHub push ──webhook──▶ Jenkins: checkout ▶ build + 313 tests ▶ images (tag = commit) ▶ Docker Hub
//                                     ▶ ansible deploy.yml (rolling update) ▶ smoke test ▶ resilience test
//
// Jenkins setup (credentials, webhook, job): docs/devops.md.
pipeline {
    agent any

    triggers {
        githubPush()                      // "GitHub hook trigger for GITScm polling"
    }

    parameters {
        booleanParam(name: 'RUN_RESILIENCE', defaultValue: true,
                description: 'After the smoke test, restart, remove and corrupt workers in the live deployment')
        string(name: 'PLATFORMS', defaultValue: 'linux/amd64,linux/arm64',
                description: 'Image architectures (one platform builds faster)')
    }

    options {
        disableConcurrentBuilds()         // one deployment at a time
        buildDiscarder(logRotator(numToKeepStr: '20'))
        timeout(time: 90, unit: 'MINUTES')
        timestamps()
    }

    environment {
        IMAGE_REPO = 'kunaljindal19'
        K8S_NS     = 'objectstore'
        BASE_URL   = 'http://objectstore.local'
    }

    stages {
        stage('Checkout') {
            steps {
                checkout scm
                script {
                    // Every build publishes and deploys its own immutable tag: the commit.
                    env.IMAGE_TAG = sh(returnStdout: true, script: 'git rev-parse --short=12 HEAD').trim()
                }
                echo "Building ${env.IMAGE_TAG} from ${env.GIT_BRANCH}"
            }
        }

        stage('Check the cluster') {
            steps {
                // Fail in seconds, not after the build, if minikube is not running (start it as your own
                // user with "minikube start", then re-run "make ansible-setup" if its IP changed).
                sh 'kubectl get nodes'
            }
        }

        stage('Build and test') {
            steps {
                // Unit tests and the in-process system tests (a real controller and 4 workers over HTTP).
                // The agent shares the VM with minikube, so the wall-clock bounds of the lock-hold test get
                // more slack here (the bound is still checked; 5 ms on an idle machine).
                sh 'mvn -B -ntp verify -Dobjectstore.test.timingSlackMs=50'
            }
            post {
                always {
                    junit allowEmptyResults: true, testResults: '**/target/surefire-reports/*.xml'
                }
            }
        }

        stage('Publish images') {
            steps {
                withCredentials([usernamePassword(credentialsId: 'dockerhub',
                        usernameVariable: 'DOCKERHUB_USER', passwordVariable: 'DOCKERHUB_TOKEN')]) {
                    sh 'echo "$DOCKERHUB_TOKEN" | docker login -u "$DOCKERHUB_USER" --password-stdin'
                    sh '''
                        if docker manifest inspect "$IMAGE_REPO/objectstore-worker:$IMAGE_TAG" > /dev/null 2>&1; then
                            echo "images $IMAGE_TAG already published (a rebuild of the same commit)"
                        else
                            make publish REPO="$IMAGE_REPO" VERSION="$IMAGE_TAG" PLATFORMS="$PLATFORMS"
                        fi
                    '''
                }
            }
        }

        stage('Deploy to Kubernetes') {
            steps {
                script { env.DEPLOY_STARTED = 'true' }
                // Ansible role "objectstore": the manifests with this tag, then waits for the rolling update
                // (workers one at a time, each only after the previous one has re-registered and resynced).
                sh 'ansible-playbook -i ansible/inventory.ini ansible/deploy.yml -e image_tag="$IMAGE_TAG"'
            }
        }

        stage('Smoke test') {
            steps {
                sh 'tests/k8s/smoke.sh'
                script { env.SMOKE_PASSED = 'true' }
            }
        }

        stage('Resilience test') {
            when { expression { return params.RUN_RESILIENCE } }
            steps {
                sh 'tests/k8s/resilience.sh'
            }
        }
    }

    post {
        failure {
            script {
                // A failed deployment or smoke test means the new images are bad: go back to the previous
                // ones (itself a rolling update). A failed resilience test is reported, not rolled back.
                if (env.DEPLOY_STARTED == 'true' && env.SMOKE_PASSED != 'true') {
                    sh '''
                        kubectl -n "$K8S_NS" rollout undo statefulset/controller || true
                        kubectl -n "$K8S_NS" rollout undo statefulset/worker || true
                        kubectl -n "$K8S_NS" rollout undo deployment/toolbox || true
                    '''
                }
            }
        }
        always {
            sh 'docker logout > /dev/null 2>&1 || true'
            sh 'kubectl -n "$K8S_NS" get pods -o wide || true'
        }
    }
}
