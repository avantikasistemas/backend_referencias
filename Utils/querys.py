from Utils.tools import Tools, CustomException
from sqlalchemy import text
import traceback
from datetime import datetime

class Querys:

    def __init__(self, db):
        self.db = db
        self.tools = Tools()
        self.query_params = dict()

    # Query para guardar referencias.
    def guardar_referencias(self, referencias: list):

        try:
            referencia_encontrada = list()
            referencia_anulada = list()
            referencia_fallida = list()
            cont = 0

            # 1. Obtener en una sola consulta todos los códigos que ya existen
            codigos = [str(ref["codigo"]).strip() for ref in referencias]
            params_in = {f"c{i}": c for i, c in enumerate(codigos)}
            placeholders = ", ".join([f":c{i}" for i in range(len(codigos))])
            sql_bulk_check = f"SELECT codigo, ref_anulada FROM referencias WHERE codigo IN ({placeholders})"
            existentes = self.db.execute(text(sql_bulk_check), params_in).fetchall()
            mapa_existentes = {row.codigo: row.ref_anulada for row in existentes}

            for ref in referencias:
                codigo = str(ref["codigo"]).strip()

                # 2. Verificar existencia usando el mapa en memoria (sin ir a BD)
                if codigo in mapa_existentes:
                    if mapa_existentes[codigo] == 'N':
                        referencia_encontrada.append(codigo)
                    else:
                        referencia_anulada.append(codigo)
                    continue

                # 3. Insertar con manejo de error individual para no detener el proceso
                try:
                    maneja_lote = ''
                    if ref["maneja_lotes"] == 'SI':
                        maneja_lote = 'S'
                    elif ref["maneja_lotes"] == 'NO':
                        maneja_lote = 'N'

                    maneja_series = ''
                    if ref["maneja_series"] == 'SI':
                        maneja_series = 'S'
                    elif ref["maneja_series"] == 'NO':
                        maneja_series = 'N'

                    controlado = ''
                    if ref["controlado"] == 'SI':
                        controlado = 'S'
                    elif ref["controlado"] == 'NO':
                        controlado = 'N'

                    fecha_creacion = datetime.now()

                    self.db.execute(
                        text("""
                        INSERT INTO referencias (codigo, descripcion, generico, clase, contable, grupo, subgrupo, nit, porcentaje_iva, costo_unitario, maneja_inventario, und_1, can_1, und_2, can_2, und_3, can_3, und_vta, und_com, porcentaje_iva_compra, fecha_creacion, maneja_lotes, subgrupo2, subgrupo3, controlado, maneja_series, codigo_enlace, calificacion_abc)
                        VALUES (:codigo, :descripcion, :generico, :clase, :contable, :grupo, :subgrupo, :nit, :porcentaje_iva, :costo_unitario, :maneja_inventario, :und_1, :can_1, :und_2, :can_2, :und_3, :can_3, :und_vta, :und_com, :porcentaje_iva_compra, :fecha_creacion, :maneja_lotes, :subgrupo2, :subgrupo3, :controlado, :maneja_series, :codigo_enlace, :calificacion_abc)
                        """), {
                            "codigo": codigo,
                            "descripcion": str(ref["descripcion"]).strip(),
                            "generico": str(ref["generico"]).strip(),
                            "clase": str(ref["clase"]).strip(),
                            "contable": str(ref["contable"]).strip(),
                            "grupo": str(ref["grupo"]).strip() if ref["grupo"] else None,
                            "subgrupo": str(ref["subgrupo"]).strip() if ref["subgrupo"] else None,
                            "nit": str(ref["nit"]).strip() if ref["nit"] else None,
                            "porcentaje_iva": ref.get("porcentaje_iva", 0),
                            "costo_unitario": ref.get("costo_unitario", 0),
                            "maneja_inventario": ref.get("maneja_inventario", ''),
                            "und_1": ref.get("und_1", ''),
                            "can_1": ref.get("can_1", ''),
                            "und_2": ref.get("und_2", ''),
                            "can_2": ref.get("can_2", ''),
                            "und_3": ref.get("und_3", ''),
                            "can_3": ref.get("can_3", ''),
                            "und_vta": ref.get("und_vta", ''),
                            "und_com": ref.get("und_com", ''),
                            "porcentaje_iva_compra": ref.get("porcentaje_iva_compra", 0),
                            "fecha_creacion": fecha_creacion,
                            "maneja_lotes": maneja_lote,
                            "subgrupo2": str(ref["subgrupo2"]).strip() if ref["subgrupo2"] else None,
                            "subgrupo3": str(ref["subgrupo3"]).strip() if ref["subgrupo3"] else None,
                            "controlado": controlado,
                            "maneja_series": maneja_series,
                            "codigo_enlace": ref.get("codigo_enlace", ''),
                            "calificacion_abc": ref.get("calificacion_abc", '')
                        }
                    )

                    # Verificar si el código ya existe en referencias_des_adi
                    result_adi = self.db.execute(
                        text("SELECT 1 FROM referencias_des_adi WHERE codigo = :codigo"),
                        {"codigo": codigo}
                    ).fetchone()

                    if result_adi:
                        self.db.execute(
                            text("""
                                UPDATE referencias_des_adi
                                SET descripcion_2 = :descripcion_2, descripcion_3 = :descripcion_3
                                WHERE codigo = :codigo
                            """), {
                                "codigo": codigo,
                                "descripcion_2": str(ref["descripcion_2"]).strip() if ref["descripcion_2"] else '',
                                "descripcion_3": str(ref["descripcion_3"]).strip() if ref["descripcion_3"] else ''
                            }
                        )
                    else:
                        self.db.execute(
                            text("""
                                INSERT INTO referencias_des_adi (codigo, descripcion_2, descripcion_3)
                                VALUES (:codigo, :descripcion_2, :descripcion_3)
                            """), {
                                "codigo": codigo,
                                "descripcion_2": str(ref["descripcion_2"]).strip() if ref["descripcion_2"] else '',
                                "descripcion_3": str(ref["descripcion_3"]).strip() if ref["descripcion_3"] else ''
                            }
                        )

                    self.db.execute(
                        text("""
                            INSERT INTO referencias_imp (codigo, costo_unitario_FOB, requiere_registro)
                            VALUES (:codigo, :costo_unitario, 'N')
                        """), {
                            "codigo": codigo,
                            "costo_unitario": ref.get("costo_unitario", 0)
                        }
                    )

                    self.db.commit()
                    cont += 1

                except Exception as e_ref:
                    self.db.rollback()
                    traceback.print_exc()
                    print(f"Error al insertar referencia {codigo}: {e_ref}")
                    referencia_fallida.append({"codigo": codigo, "error": str(e_ref)})
                    continue

            return {
                "insertados": cont,
                "encontrados": referencia_encontrada,
                "anulados": referencia_anulada,
                "fallidos": referencia_fallida
            }

        except Exception as ex:
            traceback.print_exc()
            print(str(ex))
            raise CustomException(str(ex))
        finally:
            self.db.close()

    # Query para actualizar referencias.
    def actualizar_referencias(self, sql, params):

        try:
            self.db.execute(text(sql), params)
            self.db.commit()
            return True
        except Exception as ex:
            traceback.print_exc()
            print(str(ex))
            raise CustomException(str(ex))
        finally:
            self.db.close()
