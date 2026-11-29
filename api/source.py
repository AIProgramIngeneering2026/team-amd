"""Explicitly synthetic source for a repeatable offline prototype."""
import json
from core.intermagnet import HapiResponse


class DemoSource:
    def fetch(self, parameters):
        # An empty successful result is valid HAPI and avoids fake measurements.
        source_id = 'demo/' + '/'.join(parameters[k] for k in ('observatory_id','publication_state','cadence','components'))
        return HapiResponse(source_id, 1201, {'synthetic':True, 'note':'Offline demo; no real measurements'},
                            json.dumps({'status':{'code':1201},'data':[]}))
