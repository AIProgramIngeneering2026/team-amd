class SqlUnitOfWork:
    def __init__(self, db, jobs):
        self.db, self.jobs = db, jobs

    def transaction(self):
        return self.db.transaction(write=True)

    def save_state(self, job, previous):
        self.jobs.save_state(job, previous)


SQLiteUnitOfWork = SqlUnitOfWork
