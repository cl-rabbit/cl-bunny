(in-package :cl-bunny.test)

(defclass tls-pending-test-transport (bunny::iolib-transport)
  ((pending :initform 0 :accessor mock-tls-pending)))

(defmethod bunny::transport.tls-pending ((transport tls-pending-test-transport))
  (mock-tls-pending transport))

(plan 5)

(subtest "Drain pending TLS data"
  (let ((transport (make-instance 'tls-pending-test-transport))
        (calls 0))
    (setf (slot-value transport 'bunny::reader)
          (lambda ()
            (incf calls)
            (setf (mock-tls-pending transport)
                  (case calls (1 7904) (2 3808) (otherwise 0)))))
    (bunny::transport.read-ready transport)
    (is calls 3)
    (is (mock-tls-pending transport) 0)))

(subtest "No pending data"
  (let ((transport (make-instance 'tls-pending-test-transport))
        (calls 0))
    (setf (slot-value transport 'bunny::reader)
          (lambda () (incf calls)))
    (bunny::transport.read-ready transport)
    (is calls 1)))

(subtest "Stop when no progress"
  (let ((transport (make-instance 'tls-pending-test-transport))
        (calls 0))
    (setf (slot-value transport 'bunny::reader)
          (lambda ()
            (incf calls)
            (setf (mock-tls-pending transport) 1340)))
    (bunny::transport.read-ready transport)
    (is calls 2)))

(subtest "Respect outstanding SSL operations"
  (dolist (slot '(bunny::want-read bunny::want-write))
    (let ((transport (make-instance 'tls-pending-test-transport))
          (calls 0))
      (setf (slot-value transport 'bunny::reader)
            (lambda ()
              (incf calls)
              (setf (mock-tls-pending transport) 256
                    (slot-value transport slot) (lambda () nil))))
      (bunny::transport.read-ready transport)
      (is calls 1))))

(subtest "Respect reader removal"
  (let ((transport (make-instance 'tls-pending-test-transport))
        (calls 0))
    (setf (slot-value transport 'bunny::reader)
          (lambda ()
            (incf calls)
            (setf (mock-tls-pending transport) 256
                  (slot-value transport 'bunny::reader) nil)))
    (bunny::transport.read-ready transport)
    (is calls 1)))

(finalize)
