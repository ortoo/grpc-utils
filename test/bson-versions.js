const Module = require('module');
const { expect } = require('chai');

const wrappersPath = require.resolve('../wrappers');
const versionSymbol = Symbol.for('@@mdb.bson.version');

const originalLoad = Module._load;
let bsonForWrappers;

function loadWrappersWith(bsonModule) {
  bsonForWrappers = bsonModule;
  delete require.cache[wrappersPath];
  const loaded = require('../wrappers');
  delete require.cache[wrappersPath];
  return loaded;
}

describe('bson-versions', function() {
  before(function() {
    Module._load = function(request, parent, ...rest) {
      if (request === 'bson' && parent && parent.filename === wrappersPath) {
        return typeof bsonForWrappers === 'string'
          ? originalLoad.call(this, bsonForWrappers, module, ...rest)
          : bsonForWrappers;
      }
      return originalLoad.call(this, request, parent, ...rest);
    };
  });

  after(function() {
    Module._load = originalLoad;
  });

  [
    { alias: 'bson6', major: 6 },
    { alias: 'bson7', major: 7 }
  ].forEach(({ alias, major }) => {
    describe(`with bson ${major}`, function() {
      const { ObjectId, Long } = require(alias);
      let wrappers;

      before(function() {
        wrappers = loadWrappersWith(alias);
      });

      it('resolves the expected bson major', function() {
        expect(new ObjectId()[versionSymbol]).to.equal(major);
      });

      describe('ortoo.ObjectId wrapper', function() {
        it('sends an ObjectId as its 12 raw bytes', function() {
          const objId = new ObjectId('510928d5014ce75842000009');
          const { value } = wrappers['.ortoo.ObjectId'].fromObject(objId);
          expect(value.toString('hex')).to.equal('510928d5014ce75842000009');
        });

        it('sends a hex string as its 12 raw bytes', function() {
          const { value } = wrappers['.ortoo.ObjectId'].fromObject('510928d5014ce75842000008');
          expect(value.toString('hex')).to.equal('510928d5014ce75842000008');
        });

        it('receives an instance of the same bson major as the driver', function() {
          const objId = new ObjectId();
          const received = wrappers['.ortoo.ObjectId'].toObject(
            wrappers['.ortoo.ObjectId'].fromObject(objId)
          );
          expect(received).to.be.an.instanceof(ObjectId);
          expect(received[versionSymbol]).to.equal(major);
        });

        it('receives the same id that was sent', function() {
          const objId = new ObjectId();
          const received = wrappers['.ortoo.ObjectId'].toObject(
            wrappers['.ortoo.ObjectId'].fromObject(objId)
          );
          expect(received.toString()).to.equal(objId.toString());
        });

        it('receives undefined for an empty value', function() {
          expect(wrappers['.ortoo.ObjectId'].toObject({ value: Buffer.alloc(0) })).to.equal(
            undefined
          );
        });
      });

      describe('ortoo.BSONObject wrapper', function() {
        const date = new Date('2017-01-01');
        let received;

        before(function() {
          const objId = new ObjectId('510928d5014ce75842000009');
          const wrapper = wrappers['.ortoo.BSONObject'];
          received = wrapper.toObject(
            wrapper.fromObject({
              objId,
              date,
              long: Long.fromNumber(Math.pow(2, 40)),
              nested: { ids: [objId] }
            })
          );
        });

        it('receives nested ObjectIds of the same bson major', function() {
          expect(received.objId).to.be.an.instanceof(ObjectId);
          expect(received.nested.ids[0]).to.be.an.instanceof(ObjectId);
        });

        it('receives the same ObjectId value', function() {
          expect(received.objId.toString()).to.equal('510928d5014ce75842000009');
        });

        it('receives dates unchanged', function() {
          expect(received.date.getTime()).to.equal(date.getTime());
        });

        it('receives safe-integer Longs as numbers', function() {
          expect(received.long).to.equal(Math.pow(2, 40));
        });
      });

      describe('ortoo.HybridObject wrapper', function() {
        it('receives ObjectIds of the same bson major from the bson field', function() {
          const wrapper = wrappers['.ortoo.HybridObject'];
          const received = wrapper.toObject(wrapper.fromObject({ objId: new ObjectId() }));
          expect(received.objId).to.be.an.instanceof(ObjectId);
        });
      });
    });
  });

  describe('across bson majors', function() {
    const bson6 = require('bson6');
    const bson7 = require('bson7');
    const hex = '510928d5014ce75842000009';

    it('writes byte-identical documents from either major', function() {
      const bytes6 = loadWrappersWith('bson6')['.ortoo.BSONObject'].fromObject({
        id: new bson6.ObjectId(hex),
        date: new Date('2017-01-01'),
        long: bson6.Long.fromNumber(Math.pow(2, 40))
      }).value;
      const bytes7 = loadWrappersWith('bson7')['.ortoo.BSONObject'].fromObject({
        id: new bson7.ObjectId(hex),
        date: new Date('2017-01-01'),
        long: bson7.Long.fromNumber(Math.pow(2, 40))
      }).value;

      expect(Buffer.from(bytes6).toString('hex')).to.equal(Buffer.from(bytes7).toString('hex'));
    });

    it('lets a bson 7 service read an ObjectId sent by a bson 6 service', function() {
      const wire = loadWrappersWith('bson6')['.ortoo.ObjectId'].fromObject(new bson6.ObjectId(hex));
      const received = loadWrappersWith('bson7')['.ortoo.ObjectId'].toObject(wire);
      expect(received).to.be.an.instanceof(bson7.ObjectId);
      expect(received.toString()).to.equal(hex);
    });

    it('lets a bson 6 service read an ObjectId sent by a bson 7 service', function() {
      const wire = loadWrappersWith('bson7')['.ortoo.ObjectId'].fromObject(new bson7.ObjectId(hex));
      const received = loadWrappersWith('bson6')['.ortoo.ObjectId'].toObject(wire);
      expect(received).to.be.an.instanceof(bson6.ObjectId);
      expect(received.toString()).to.equal(hex);
    });
  });

  describe('startup check', function() {
    class FutureObjectId {}
    FutureObjectId.prototype[versionSymbol] = 8;

    it('refuses to load with an unsupported bson major', function() {
      expect(() => loadWrappersWith({ ObjectId: FutureObjectId })).to.throw(
        '@ortoo/grpc-utils supports bson 6 or 7 but found 8'
      );
    });

    it('loads with the installed bson', function() {
      expect(() => loadWrappersWith('bson')).not.to.throw();
    });
  });
});
